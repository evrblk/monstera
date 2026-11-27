package shardworker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
)

// gateFixture is a worker instance that was built without a running supervisor,
// so a test can drive the gate on its own.
func gateFixture(t *testing.T, be *fakeBackend) (*workerInstance, Host) {
	t.Helper()
	rt := newTestRuntime()
	spec := Spec{Name: "w", New: func(Host) Worker { return testWorker(blockUntilCancelledFn) }}
	shard := &cluster.Shard{Id: "s1", LowerBound: 0, UpperBound: 100, State: cluster.ShardState_SHARD_STATE_ACTIVE}
	ws := NewSet(be, "Core", shard, []Spec{spec}, rt.Runtime)
	be.becomeLeader()
	inst := newWorkerInstance(ws.sups[0], be.term.Load())
	t.Cleanup(func() { ws.Shutdown(StopNodeStopping) })
	return inst, inst.host
}

func blockUntilCancelledFn(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func TestSupervisorRunsOnlyWhileLeader(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	_, started := newTestSet(t, be, rt, blockUntilCancelled)

	requireNotStarted(t, started, 100*time.Millisecond)

	be.becomeLeader()
	w := waitStarted(t, started)
	require.EqualValues(t, 1, be.barriers.Load(), "a start costs exactly one barrier")

	be.loseLeadership()
	requireStopCause(t, w, StopLeadershipLost)

	be.becomeLeader()
	w2 := waitStarted(t, started)
	require.EqualValues(t, 2, be.barriers.Load(), "regaining leadership warms up again")
	require.NoError(t, w2.ctx.Err())
}

func TestSupervisorDetectsLeadershipLostAndRegainedByTerm(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	_, started := newTestSet(t, be, rt, blockUntilCancelled)

	be.becomeLeader()
	w := waitStarted(t, started)

	// Leadership was lost and regained between two polls: the state still reads
	// Leader and no signal is delivered, only the term moved.
	be.term.Store(3)
	requireStopCause(t, w, StopTermChanged)

	w2 := waitStarted(t, started)
	require.EqualValues(t, 2, be.barriers.Load())

	// The new instance proposes under the new term; the old instance cannot.
	data, err := w2.host.Propose(context.Background(), []byte("x"), 0, false)
	require.NoError(t, err)
	require.Equal(t, "ok:x", string(data))
	_, err = w.host.Propose(context.Background(), []byte("x"), 0, false)
	require.Error(t, err)
}

func TestSupervisorWaitsForNodeReady(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	rt.ready.Store(false)
	_, started := newTestSet(t, be, rt, blockUntilCancelled)

	be.becomeLeader()
	requireNotStarted(t, started, 100*time.Millisecond)

	rt.ready.Store(true)
	w := waitStarted(t, started)

	rt.ready.Store(false)
	requireStopCause(t, w, StopNodeStopping)
}

func TestSupervisorOnlyRunsActiveShards(t *testing.T) {
	for _, phase := range []cluster.ShardState{
		cluster.ShardState_SHARD_STATE_SPLITTING,
		cluster.ShardState_SHARD_STATE_ACTIVATING,
		cluster.ShardState_SHARD_STATE_INACTIVE,
	} {
		t.Run(phase.String(), func(t *testing.T) {
			be := newFakeBackend(t)
			be.phase.Store(int32(phase))
			rt := newTestRuntime()
			_, started := newTestSet(t, be, rt, blockUntilCancelled)

			be.becomeLeader()
			requireNotStarted(t, started, 100*time.Millisecond)

			be.phase.Store(int32(cluster.ShardState_SHARD_STATE_ACTIVE))
			w := waitStarted(t, started)

			be.phase.Store(int32(phase))
			requireStopCause(t, w, StopShardInactive)
		})
	}
}

func TestSupervisorStopsWhenShardFreezes(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	_, started := newTestSet(t, be, rt, blockUntilCancelled)

	be.becomeLeader()
	w := waitStarted(t, started)
	be.frozenF.Store(true)
	requireStopCause(t, w, StopShardInactive)
}

func TestSupervisorDisabledByNode(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	rt.IsDisabled = DisabledMatcher([]string{"Core/w"})
	ws, started := newTestSet(t, be, rt, blockUntilCancelled)

	be.becomeLeader()
	requireNotStarted(t, started, 100*time.Millisecond)

	states := ws.States()
	require.Len(t, states, 1)
	require.True(t, states[0].Disabled, "a node-disabled worker reports itself disabled")
	require.False(t, states[0].Running)
}

func TestSupervisorStopsWhenReplicaRemoved(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	ws, started := newTestSet(t, be, rt, blockUntilCancelled)

	be.becomeLeader()
	w := waitStarted(t, started)

	be.removed.Store(true)
	ws.Shutdown(StopReplicaRemoved)
	requireStopCause(t, w, StopReplicaRemoved)
	require.True(t, ws.wait(2*time.Second), "supervisors exit after shutdown")
}

func TestBarrierWaitIsBounded(t *testing.T) {
	be := newFakeBackend(t)
	var hang atomic.Bool
	hang.Store(true)
	be.barrierFn = func(ctx context.Context) error {
		if hang.Load() {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	rt := newTestRuntime()
	_, started := newTestSet(t, be, rt, blockUntilCancelled)

	be.becomeLeader()
	requireNotStarted(t, started, 600*time.Millisecond)
	require.GreaterOrEqual(t, be.barriers.Load(), int32(2), "a barrier that never resolves is abandoned and retried")

	hang.Store(false)
	waitStarted(t, started)
}

func TestWorkerPanicIsContainedAndRestarted(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	var runs atomic.Int32
	ws, started := newTestSet(t, be, rt, func(ctx context.Context, _ Host) error {
		if runs.Add(1) <= 2 {
			panic("boom")
		}
		<-ctx.Done()
		return nil
	})

	be.becomeLeader()
	waitStarted(t, started)
	waitStarted(t, started)
	waitStarted(t, started)

	labels := ws.sups[0].labels
	require.GreaterOrEqual(t, testutil.ToFloat64(workerExitsTotal.WithLabelValues(append(append([]string{}, labels...), "panic")...)), 2.0)

	require.Eventually(t, func() bool {
		st := ws.States()[0]
		return st.Running && st.Restarts >= 2
	}, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, raft.Leader, be.RaftState(), "a worker panic never touches leadership")
}

func TestWorkerReturningEarlyIsRestarted(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	var runs atomic.Int32
	ws, started := newTestSet(t, be, rt, func(ctx context.Context, _ Host) error {
		if runs.Add(1) == 1 {
			return errors.New("transient")
		}
		<-ctx.Done()
		return nil
	})

	be.becomeLeader()
	waitStarted(t, started)
	waitStarted(t, started)

	labels := ws.sups[0].labels
	require.EqualValues(t, 1, testutil.ToFloat64(workerExitsTotal.WithLabelValues(append(append([]string{}, labels...), "error")...)))
	require.Equal(t, "transient", ws.States()[0].LastError)
}

func TestStuckWorkerIsAbandonedAndReplacedUpToTheCap(t *testing.T) {
	be := newFakeBackend(t)
	// This test is about the cap itself; the hand-off at the cap has its own.
	be.transferKeepsLeadership.Store(true)
	rt := newTestRuntime()
	release := make(chan struct{})
	ws, started := newTestSet(t, be, rt, func(ctx context.Context, _ Host) error {
		<-release // ignores ctx on purpose
		return nil
	})
	labels := ws.sups[0].labels

	be.becomeLeader()
	first := waitStarted(t, started)
	be.loseLeadership()

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(workerStopTimeoutsTotal.WithLabelValues(labels...)) == 1
	}, 5*time.Second, 5*time.Millisecond, "the stop timeout fires")
	require.EqualValues(t, 1, testutil.ToFloat64(workerLeaked.WithLabelValues(labels...)))

	// The abandoned instance cannot write to the shard any more, whatever context
	// it uses.
	before := be.enqueued()
	_, err := first.host.Propose(context.Background(), []byte("zombie"), 0, false)
	require.ErrorIs(t, err, ErrWorkerHalted)
	require.Equal(t, before, be.enqueued(), "a zombie's proposal never reaches raft")

	// Replacements start while fewer than the cap are abandoned.
	be.becomeLeader()
	waitStarted(t, started)
	be.loseLeadership()
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(workerLeaked.WithLabelValues(labels...)) == 2
	}, 5*time.Second, 5*time.Millisecond)

	// At the cap the worker stays down while the node keeps leading.
	be.becomeLeader()
	requireNotStarted(t, started, 150*time.Millisecond)

	// Once the abandoned instances return, the worker comes back.
	close(release)
	waitStarted(t, started)
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(workerLeaked.WithLabelValues(labels...)) == 0
	}, 5*time.Second, 5*time.Millisecond)
}

func TestStallDetection(t *testing.T) {
	t.Run("a worker that reports progress and then hangs is restarted", func(t *testing.T) {
		be := newFakeBackend(t)
		rt := newTestRuntime()
		rt.Config.StallTimeout = 60 * time.Millisecond
		ws, started := newTestSet(t, be, rt, func(ctx context.Context, host Host) error {
			host.Progress()
			<-ctx.Done()
			return nil
		})

		be.becomeLeader()
		w := waitStarted(t, started)
		requireStopCause(t, w, StopStalled)
		waitStarted(t, started)

		labels := ws.sups[0].labels
		require.GreaterOrEqual(t, testutil.ToFloat64(workerExitsTotal.WithLabelValues(append(append([]string{}, labels...), "stalled")...)), 1.0)
	})

	t.Run("a worker that keeps reporting progress is left alone", func(t *testing.T) {
		be := newFakeBackend(t)
		rt := newTestRuntime()
		rt.Config.StallTimeout = 60 * time.Millisecond
		_, started := newTestSet(t, be, rt, func(ctx context.Context, host Host) error {
			for ctx.Err() == nil {
				host.Progress()
				time.Sleep(10 * time.Millisecond)
			}
			return nil
		})

		be.becomeLeader()
		w := waitStarted(t, started)
		time.Sleep(300 * time.Millisecond)
		require.NoError(t, w.ctx.Err())
	})

	t.Run("a worker that never reports progress is not stall-checked", func(t *testing.T) {
		be := newFakeBackend(t)
		rt := newTestRuntime()
		rt.Config.StallTimeout = 30 * time.Millisecond
		_, started := newTestSet(t, be, rt, blockUntilCancelled)

		be.becomeLeader()
		w := waitStarted(t, started)
		time.Sleep(200 * time.Millisecond)
		require.NoError(t, w.ctx.Err())
	})
}

func TestFatalReadStopsTheWorkerForGood(t *testing.T) {
	be := newFakeBackend(t)
	be.readFn = func(fn func(log *slog.Logger) error) error { return ErrReplicaFatal }
	rt := newTestRuntime()
	_, started := newTestSet(t, be, rt, func(ctx context.Context, host Host) error {
		return host.ReadLocal(func(*slog.Logger) error { return nil })
	})

	be.becomeLeader()
	waitStarted(t, started)

	// Not restarted, even though the node is still leader and everything else is
	// fine.
	requireNotStarted(t, started, 200*time.Millisecond)
	be.loseLeadership()
	be.becomeLeader()
	requireNotStarted(t, started, 200*time.Millisecond)
}

func TestProposeGate(t *testing.T) {
	tests := []struct {
		name    string
		prepare func(be *fakeBackend, inst *workerInstance)
		wantErr error
		reached bool
	}{
		{name: "passes when leader and active", prepare: func(*fakeBackend, *workerInstance) {}, reached: true},
		{name: "halted instance", prepare: func(_ *fakeBackend, inst *workerInstance) { inst.cancel(StopLeadershipLost); inst.halt() }, wantErr: ErrWorkerHalted},
		{name: "cancelled instance before halt", prepare: func(_ *fakeBackend, inst *workerInstance) { inst.cancel(StopLeadershipLost) }, wantErr: ErrWorkerHalted},
		{name: "removed replica", prepare: func(be *fakeBackend, _ *workerInstance) { be.removed.Store(true) }, wantErr: ErrWorkerHalted},
		{name: "splitting shard", prepare: func(be *fakeBackend, _ *workerInstance) {
			be.phase.Store(int32(cluster.ShardState_SHARD_STATE_SPLITTING))
		}, wantErr: ErrWorkerHalted},
		{name: "frozen shard", prepare: func(be *fakeBackend, _ *workerInstance) { be.frozenF.Store(true) }, wantErr: ErrShardFrozen},
		{name: "no longer leader", prepare: func(be *fakeBackend, _ *workerInstance) { be.state.Store(int32(raft.Follower)) }, wantErr: ErrNotLeader},
		{name: "leader again in a later term", prepare: func(be *fakeBackend, _ *workerInstance) { be.term.Store(9) }, wantErr: ErrNotLeader},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			be := newFakeBackend(t)
			inst, host := gateFixture(t, be)
			tt.prepare(be, inst)

			data, err := host.Propose(context.Background(), []byte("req"), 5, true)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.Zero(t, be.enqueued(), "a rejected proposal never reaches raft")
				return
			}
			require.NoError(t, err)
			require.Equal(t, "ok:req", string(data))
			require.Equal(t, 1, be.enqueued())
		})
	}
}

func TestProposeLoadsThePhaseOnce(t *testing.T) {
	be := newFakeBackend(t)
	be.flipPhaseAfterFirstLoad = true
	_, host := gateFixture(t, be)

	// The shard "starts splitting" right after the gate's check. The routing
	// stamp must come from the very value the gate checked, so the update goes out
	// under ACTIVE and is never stamped for a split it was not checked against.
	_, err := host.Propose(context.Background(), []byte("req"), 0, false)
	require.NoError(t, err)
	require.EqualValues(t, 1, be.phaseLoads.Load(), "one load serves the check and the routing")
	be.enqueueMu.Lock()
	defer be.enqueueMu.Unlock()
	require.Equal(t, []cluster.ShardState{cluster.ShardState_SHARD_STATE_ACTIVE}, be.enqueuedPhases)
}

func TestProposeMapsErrorsFromRaft(t *testing.T) {
	tests := []struct {
		name string
		err  error
		is   []error
		stat string
	}{
		{"frozen after commit", ErrShardFrozen, []error{ErrWorkerHalted, ErrShardFrozen}, "frozen"},
		{"leadership lost in flight", raft.ErrLeadershipLost, []error{ErrNotLeader, raft.ErrLeadershipLost}, "not_leader"},
		{"enqueue timeout", raft.ErrEnqueueTimeout, []error{raft.ErrEnqueueTimeout}, "enqueue_timeout"},
		{"raft shut down", raft.ErrShutdown, []error{ErrWorkerHalted}, "halted"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			be := newFakeBackend(t)
			be.enqueueFn = func() UpdateWaiter { return immediateWaiter{err: tt.err} }
			inst, host := gateFixture(t, be)

			_, err := host.Propose(context.Background(), nil, 0, false)
			for _, want := range tt.is {
				require.ErrorIs(t, err, want)
			}
			require.Eventually(t, func() bool {
				labels := append(append([]string{}, inst.sup.labels...), tt.stat)
				return testutil.ToFloat64(workerProposalsTotal.WithLabelValues(labels...)) == 1
			}, 5*time.Second, time.Millisecond)
		})
	}
}

func TestProposalSlotsAreBoundedAndReleasedWhenTheFutureResolves(t *testing.T) {
	be := newFakeBackend(t)
	release := make(chan struct{})
	be.enqueueFn = func() UpdateWaiter { return blockedWaiter{release: release} }
	inst, host := gateFixture(t, be)

	// Fill every slot (the test runtime allows 4 in flight).
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = host.Propose(context.Background(), nil, 0, false)
		}()
	}
	require.Eventually(t, func() bool { return be.enqueued() == 4 }, 5*time.Second, time.Millisecond)

	// The fifth waits for a slot and honors its context.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := host.Propose(ctx, nil, 0, false)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 4, be.enqueued(), "no waiter is spawned beyond the limit")

	// A caller that gives up early leaves its proposal's outcome unknown, and its
	// slot stays taken until the future actually resolves.
	close(release)
	wg.Wait()
	require.Eventually(t, func() bool { return len(inst.slots) == 0 }, 5*time.Second, time.Millisecond)

	be.enqueueFn = nil
	_, err = host.Propose(context.Background(), nil, 0, false)
	require.NoError(t, err)
}

func TestProposeReturnsEarlyOnCancellationWithUnknownOutcome(t *testing.T) {
	be := newFakeBackend(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	be.enqueueFn = func() UpdateWaiter { return blockedWaiter{release: release} }
	inst, host := gateFixture(t, be)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := host.Propose(ctx, nil, 0, false)
		errCh <- err
	}()
	require.Eventually(t, func() bool { return be.enqueued() == 1 }, 5*time.Second, time.Millisecond)

	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	require.Len(t, inst.slots, 1, "the slot is held until the raft future resolves")

	// Stopping the instance also releases a caller that waits with a context that
	// never ends.
	go func() {
		_, err := host.Propose(context.Background(), nil, 0, false)
		errCh <- err
	}()
	require.Eventually(t, func() bool { return be.enqueued() == 2 }, 5*time.Second, time.Millisecond)
	inst.cancel(StopLeadershipLost)
	require.ErrorIs(t, <-errCh, ErrWorkerHalted)
}

// TestHaltIsAPostCondition checks the gate's guarantee: once halt returns, no
// proposal of the instance reaches raft any more, however many are racing it.
func TestHaltIsAPostCondition(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	rt.Config.MaxInflight = 1000
	be.enqueueFn = func() UpdateWaiter { return immediateWaiter{} }
	inst, host := gateFixture(t, be)
	_ = rt

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = host.Propose(context.Background(), nil, 0, false)
			}
		}()
	}

	require.Eventually(t, func() bool { return be.enqueued() > 100 }, 5*time.Second, time.Millisecond)
	inst.cancel(StopLeadershipLost)
	inst.halt()
	atHalt := be.enqueued()

	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
	require.Equal(t, atHalt, be.enqueued(), "nothing is enqueued after halt returned")
}

// TestStopRejectsAtOnceEvenWhileHaltWaitsForAStuckEnqueue covers the
// removal-latency case: an enqueue that is stuck inside raft holds the gate's
// shared lock, halt waits for it, and a new proposal must still be rejected
// immediately instead of queuing behind halt.
func TestStopRejectsAtOnceEvenWhileHaltWaitsForAStuckEnqueue(t *testing.T) {
	be := newFakeBackend(t)
	stuck := make(chan struct{})
	entered := make(chan struct{}, 1)
	be.enqueueFn = func() UpdateWaiter {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-stuck
		return immediateWaiter{}
	}
	inst, host := gateFixture(t, be)

	go func() { _, _ = host.Propose(context.Background(), nil, 0, false) }()
	<-entered

	inst.cancel(StopLeadershipLost)
	halted := make(chan struct{})
	go func() {
		inst.halt()
		close(halted)
	}()
	select {
	case <-halted:
		t.Fatal("halt must wait for the enqueue that holds the gate")
	case <-time.After(50 * time.Millisecond):
	}

	start := time.Now()
	_, err := host.Propose(context.Background(), nil, 0, false)
	require.ErrorIs(t, err, ErrWorkerHalted)
	require.Less(t, time.Since(start), 40*time.Millisecond, "a new proposal does not queue behind halt")

	close(stuck)
	<-halted
}

func TestReadLocal(t *testing.T) {
	t.Run("runs fn", func(t *testing.T) {
		be := newFakeBackend(t)
		_, host := gateFixture(t, be)
		called := false
		require.NoError(t, host.ReadLocal(func(*slog.Logger) error { called = true; return nil }))
		require.True(t, called)
	})

	t.Run("halted instance never reaches the core", func(t *testing.T) {
		be := newFakeBackend(t)
		be.readFn = func(func(*slog.Logger) error) error {
			t.Fatal("a halted instance must not read")
			return nil
		}
		inst, host := gateFixture(t, be)
		inst.cancel(StopLeadershipLost)
		inst.halt()
		require.ErrorIs(t, host.ReadLocal(func(*slog.Logger) error { return nil }), ErrWorkerHalted)
	})

	t.Run("removed replica", func(t *testing.T) {
		be := newFakeBackend(t)
		_, host := gateFixture(t, be)
		be.removed.Store(true)
		require.ErrorIs(t, host.ReadLocal(func(*slog.Logger) error { return nil }), ErrWorkerHalted)
	})

	t.Run("a fatal read is flagged on the instance", func(t *testing.T) {
		be := newFakeBackend(t)
		be.readFn = func(func(*slog.Logger) error) error { return ErrReplicaFatal }
		inst, host := gateFixture(t, be)
		require.ErrorIs(t, host.ReadLocal(func(*slog.Logger) error { return nil }), ErrReplicaFatal)
		require.True(t, inst.fatal.Load())
	})
}

func TestWorkerNamesAreValidated(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	shard := &cluster.Shard{Id: "s1", State: cluster.ShardState_SHARD_STATE_ACTIVE}
	factory := func(Host) Worker { return testWorker(blockUntilCancelledFn) }

	for _, bad := range []string{"", "a/b", "*", "has space"} {
		require.Panics(t, func() {
			NewSet(be, "Core", shard, []Spec{{Name: bad, New: factory}}, rt.Runtime)
		}, "name %q", bad)
	}
	require.Panics(t, func() {
		NewSet(be, "Core", shard, []Spec{{Name: "a", New: factory}, {Name: "a", New: factory}}, rt.Runtime)
	})
	require.Panics(t, func() {
		NewSet(be, "Core", shard, []Spec{{Name: "a"}}, rt.Runtime)
	})
	require.NotPanics(t, func() {
		NewSet(be, "Core", shard, []Spec{{Name: "gc-1_x", New: factory}}, rt.Runtime)
	})
}

func TestWorkerHostShardIsACopy(t *testing.T) {
	be := newFakeBackend(t)
	_, host := gateFixture(t, be)
	s := host.Shard()
	require.Equal(t, "s1", s.Id)
	require.Equal(t, cluster.ShardState_SHARD_STATE_ACTIVE, s.State)
	s.Id = "mutated"
	require.Equal(t, "s1", host.Shard().Id)
}

func TestRestartBackoff(t *testing.T) {
	b := restartBackoff{min: time.Second, max: 8 * time.Second}
	require.Equal(t, time.Second, b.next(0))
	require.Equal(t, 2*time.Second, b.next(0))
	require.Equal(t, 4*time.Second, b.next(0))
	require.Equal(t, 8*time.Second, b.next(0))
	require.Equal(t, 8*time.Second, b.next(0), "capped")
	require.Equal(t, time.Second, b.next(16*time.Second), "a long-lived worker starts over")
}

// A worker that returns because leadership just moved (it saw a failed proposal
// and gave up) is not failing: it must not earn a restart backoff or a restart
// count, and the exit is attributed to the stop condition.
func TestWorkerEndingBecauseOfAStopConditionIsNotAFailure(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	rt.Config.BackoffMin = 10 * time.Second // a failure would keep the worker down for the whole test
	rt.Config.BackoffMax = 10 * time.Second
	var runs atomic.Int32
	flipped := make(chan struct{})
	ws, started := newTestSet(t, be, rt, func(ctx context.Context, _ Host) error {
		if runs.Add(1) == 1 {
			// Leadership moves, and the worker notices before the supervisor does.
			be.state.Store(int32(raft.Follower))
			close(flipped)
			return ErrNotLeader
		}
		<-ctx.Done()
		return nil
	})

	be.becomeLeader()
	waitStarted(t, started)
	<-flipped

	// Let the supervisor process the exit while the replica is still a follower.
	require.Eventually(t, func() bool { return !ws.States()[0].Running }, 5*time.Second, time.Millisecond)

	// Leadership returns: the worker restarts at once, not after a backoff.
	be.becomeLeader()
	waitStarted(t, started)

	labels := ws.sups[0].labels
	require.EqualValues(t, 1, testutil.ToFloat64(workerExitsTotal.WithLabelValues(append(append([]string{}, labels...), string(StopLeadershipLost))...)))
	require.EqualValues(t, 0, testutil.ToFloat64(workerExitsTotal.WithLabelValues(append(append([]string{}, labels...), "error")...)))
	require.Zero(t, ws.States()[0].Restarts)
}

// TestDisabledMatcher covers the three forms of a disabled worker entry.
func TestDisabledMatcher(t *testing.T) {
	tests := []struct {
		name     string
		patterns []string
		core     string
		worker   string
		want     bool
	}{
		{"none", nil, "Core", "gc", false},
		{"exact", []string{"Core/gc"}, "Core", "gc", true},
		{"other worker", []string{"Core/gc"}, "Core", "cron", false},
		{"other core", []string{"Core/gc"}, "Other", "gc", false},
		{"whole core", []string{"Core/*"}, "Core", "cron", true},
		{"whole core other", []string{"Core/*"}, "Other", "cron", false},
		{"everything", []string{"*"}, "Any", "thing", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, DisabledMatcher(tt.patterns)(tt.core, tt.worker))
		})
	}
}

// leakToTheCap makes a worker that ignores cancellation lose leadership twice,
// so that two abandoned instances are alive (the test runtime's cap), and leaves
// the replica a follower.
func leakToTheCap(t *testing.T, be *fakeBackend, ws *Set, started <-chan startedWorker) {
	t.Helper()
	labels := ws.sups[0].labels
	for want := 1; want <= 2; want++ {
		be.becomeLeader()
		waitStarted(t, started)
		be.loseLeadership()
		require.Eventually(t, func() bool {
			return testutil.ToFloat64(workerLeaked.WithLabelValues(labels...)) == float64(want)
		}, 5*time.Second, 5*time.Millisecond)
	}
}

// With too many abandoned instances a worker cannot run on the replica that
// leads, and no other replica runs workers, so the replica hands leadership to
// another one, whose worker has a clean slate, and says so in its state.
func TestAtTheLeakCapLeadershipIsHandedOff(t *testing.T) {
	newSet := func(t *testing.T) (*fakeBackend, *Set, <-chan startedWorker, func()) {
		be := newFakeBackend(t)
		rt := newTestRuntime() // cap 2, stop timeout 150 ms: hand-off cooldown 1.5 s
		gate := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(gate) }) }
		t.Cleanup(release)
		ws, started := newTestSet(t, be, rt, func(ctx context.Context, _ Host) error {
			<-gate // ignores ctx on purpose
			return nil
		})
		leakToTheCap(t, be, ws, started)
		return be, ws, started, release
	}

	t.Run("hands leadership off and is no longer blocked once it stopped leading", func(t *testing.T) {
		be, ws, started, release := newSet(t)
		labels := ws.sups[0].labels

		be.becomeLeader()
		require.Eventually(t, func() bool { return be.transfers.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
		require.Eventually(t, func() bool {
			return testutil.ToFloat64(workerHandoffsTotal.WithLabelValues(append(append([]string{}, labels...), "ok")...)) == 1
		}, 5*time.Second, 5*time.Millisecond)
		require.Eventually(t, func() bool { return !ws.States()[0].Blocked }, 5*time.Second, 5*time.Millisecond,
			"a replica that is not the leader is not blocked: nothing is wanted from it")
		require.Equal(t, 2, ws.States()[0].LeakedInstances)
		requireNotStarted(t, started, 100*time.Millisecond)

		// Once the abandoned instances return, leadership can come back and the
		// worker runs again.
		release()
		require.Eventually(t, func() bool { return ws.States()[0].LeakedInstances == 0 }, 5*time.Second, 5*time.Millisecond)
		be.becomeLeader()
		waitStarted(t, started)
	})

	t.Run("is visible as blocked, and the hand-off is rate limited", func(t *testing.T) {
		be, ws, started, release := newSet(t)
		labels := ws.sups[0].labels
		be.transferKeepsLeadership.Store(true) // the transfer achieves nothing
		be.transferErr = errors.New("no healthy follower")

		be.becomeLeader()
		require.Eventually(t, func() bool { return be.transfers.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
		require.Eventually(t, func() bool {
			st := ws.States()[0]
			return st.Blocked && st.LeakedInstances == 2 && !st.Running
		}, 5*time.Second, 5*time.Millisecond, "the worker must say it is blocked")
		require.EqualValues(t, 1, testutil.ToFloat64(workerHandoffsTotal.WithLabelValues(append(append([]string{}, labels...), "error")...)))

		// Polling every few milliseconds must not turn into a transfer storm.
		time.Sleep(600 * time.Millisecond)
		require.EqualValues(t, 1, be.transfers.Load(), "hand-offs happen at most once per cooldown")

		// After the cooldown it tries again.
		require.Eventually(t, func() bool { return be.transfers.Load() == 2 }, 5*time.Second, 10*time.Millisecond)

		// The abandoned instances return: no longer blocked, and it starts.
		release()
		waitStarted(t, started)
		require.False(t, ws.States()[0].Blocked)
	})

	t.Run("a worker below the cap never hands off", func(t *testing.T) {
		be := newFakeBackend(t)
		rt := newTestRuntime()
		_, started := newTestSet(t, be, rt, blockUntilCancelled)
		be.becomeLeader()
		waitStarted(t, started)
		time.Sleep(100 * time.Millisecond)
		require.Zero(t, be.transfers.Load())
	})
}
