package shardworker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/cluster"
)

// RunEvery waits out its interval idle, and a wait is not a hang: an interval
// longer than the stall timeout must not get the worker stopped, while a tick
// that does hang still is.
func TestStallDetectionIgnoresTheIdleWaitOfRunEvery(t *testing.T) {
	t.Run("a long interval is not a stall", func(t *testing.T) {
		be := newFakeBackend(t)
		rt := newTestRuntime()
		rt.Config.StallTimeout = 40 * time.Millisecond
		_, started := newTestSet(t, be, rt, func(ctx context.Context, _ Host) error {
			return RunEvery(time.Hour, time.Second, func(context.Context) error { return nil }).Run(ctx)
		})

		be.becomeLeader()
		w := waitStarted(t, started)
		time.Sleep(300 * time.Millisecond)
		require.NoError(t, w.ctx.Err(), "waiting for the next tick was mistaken for a stall")
		requireNotStarted(t, started, 10*time.Millisecond)
	})

	t.Run("a hanging tick is a stall", func(t *testing.T) {
		be := newFakeBackend(t)
		rt := newTestRuntime()
		rt.Config.StallTimeout = 60 * time.Millisecond
		_, started := newTestSet(t, be, rt, func(ctx context.Context, _ Host) error {
			// The tick blocks for good, ignoring its tick timeout.
			return RunEvery(time.Millisecond, time.Hour, func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			}).Run(ctx)
		})

		be.becomeLeader()
		w := waitStarted(t, started)
		requireStopCause(t, w, StopStalled)
	})
}

// A factory that panics or returns nothing is the worker's own failure: it backs
// off instead of re-running a barrier and logging a stack at the poll rate.
func TestFailingFactoryBacksOff(t *testing.T) {
	for name, factory := range map[string]func(Host) Worker{
		"panic": func(Host) Worker { panic("no") },
		"nil":   func(Host) Worker { return nil },
	} {
		t.Run(name, func(t *testing.T) {
			be := newFakeBackend(t)
			rt := newTestRuntime()
			rt.Config.BackoffMin = 100 * time.Millisecond
			rt.Config.BackoffMax = 400 * time.Millisecond
			shard := &cluster.Shard{Id: "s1", State: cluster.ShardState_SHARD_STATE_ACTIVE}
			ws := NewSet(be, "Core", shard, []Spec{{Name: "w", New: factory}}, rt.Runtime)
			ws.Start()
			t.Cleanup(func() { ws.Shutdown(StopNodeStopping); ws.wait(2 * time.Second) })

			be.becomeLeader()
			time.Sleep(700 * time.Millisecond)

			// Without a backoff the poll interval (5 ms) would allow about a hundred
			// attempts; with 100/200/400 ms there are a handful.
			require.Less(t, be.barriers.Load(), int32(10))
			require.GreaterOrEqual(t, ws.States()[0].Restarts, 2)
			require.NotEmpty(t, ws.States()[0].LastError)

			reason := "panic"
			if name == "nil" {
				reason = "error"
			}
			labels := append(append([]string{}, ws.sups[0].labels...), reason)
			require.GreaterOrEqual(t, testutil.ToFloat64(workerExitsTotal.WithLabelValues(labels...)), 2.0)
		})
	}
}

// An instance whose factory failed never ran, but the factory had its host: the
// gate must be closed.
func TestFailedFactoryClosesTheHostsGate(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	hosts := make(chan Host, 8)
	shard := &cluster.Shard{Id: "s1", State: cluster.ShardState_SHARD_STATE_ACTIVE}
	ws := NewSet(be, "Core", shard, []Spec{{Name: "w", New: func(h Host) Worker {
		hosts <- h
		panic("after leaking the host")
	}}}, rt.Runtime)
	ws.Start()
	t.Cleanup(func() { ws.Shutdown(StopNodeStopping); ws.wait(2 * time.Second) })

	be.becomeLeader()
	var leaked Host
	select {
	case leaked = <-hosts:
	case <-time.After(5 * time.Second):
		t.Fatal("factory never ran")
	}
	// The supervisor closes the gate right after the factory panics; a probe may
	// slip in before that, none may after.
	require.Eventually(t, func() bool {
		_, err := leaked.Propose(context.Background(), nil, 0, false)
		return errors.Is(err, ErrWorkerHalted)
	}, 5*time.Second, time.Millisecond)
	enqueued := be.enqueued()
	for range 50 {
		_, err := leaked.Propose(context.Background(), nil, 0, false)
		require.ErrorIs(t, err, ErrWorkerHalted)
	}
	require.Equal(t, enqueued, be.enqueued(), "a failed instance's host proposed after its gate closed")
}

// A stopped instance that ignored cancellation must not write the live worker's
// state, nor bring back a series the supervisor deleted when it exited.
func TestAbandonedInstanceCannotTouchPublishedState(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	ws := newTestWorkerSetUnstarted(t, be, rt)
	sup := ws.sups[0]

	old := newWorkerInstance(sup, 1)
	live := newWorkerInstance(sup, 2)
	sup.mu.Lock()
	sup.current = live
	sup.mu.Unlock()

	// A tick of the old instance is dropped: it must not reset or raise the live
	// worker's failure count.
	sup.recordTick(live, "error", errors.New("live failure"))
	sup.recordTick(old, "ok", nil)
	sup.recordTick(old, "error", errors.New("zombie failure"))
	require.Equal(t, 1, ws.States()[0].ConsecutiveFailures)
	require.Equal(t, "live failure", ws.States()[0].LastError)

	// Once the supervisor deleted its series, nothing recreates them.
	sup.closeMetrics()
	before := testutil.CollectAndCount(workerLastProgress) + testutil.CollectAndCount(workerLeaked) +
		testutil.CollectAndCount(workerLastSuccess) + testutil.CollectAndCount(workerRunning)
	live.markProgress()
	sup.adjustLeaked(1)
	sup.recordTick(live, "ok", nil)
	sup.setRunning(true)
	after := testutil.CollectAndCount(workerLastProgress) + testutil.CollectAndCount(workerLeaked) +
		testutil.CollectAndCount(workerLastSuccess) + testutil.CollectAndCount(workerRunning)
	require.Equal(t, before, after, "a late write recreated a deleted series")
}

// newTestWorkerSetUnstarted builds a one-worker set without starting its
// supervisor, for tests that drive the supervisor's internals directly.

func newTestWorkerSetUnstarted(t *testing.T, be *fakeBackend, rt *testRuntime) *Set {
	t.Helper()
	shard := &cluster.Shard{Id: "s1", State: cluster.ShardState_SHARD_STATE_ACTIVE}
	spec := Spec{Name: "w", New: func(Host) Worker { return testWorker(blockUntilCancelledFn) }}
	ws := NewSet(be, "Core", shard, []Spec{spec}, rt.Runtime)
	t.Cleanup(func() { ws.Shutdown(StopNodeStopping) })
	return ws
}

func TestCancelledCallerNeverEnqueues(t *testing.T) {
	be := newFakeBackend(t)
	_, host := gateFixture(t, be)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// A free slot and a cancelled context made the old code pick at random.
	for range 200 {
		_, err := host.Propose(ctx, nil, 0, false)
		require.ErrorIs(t, err, context.Canceled)
	}
	require.Zero(t, be.enqueued())
}
