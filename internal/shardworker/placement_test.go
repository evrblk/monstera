package shardworker

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
)

// newReplicaSet starts a worker named "w" that runs on every replica.
func newReplicaSet(t *testing.T, be *fakeBackend, rt *testRuntime, run func(ctx context.Context, host Host) error) (*Set, <-chan startedWorker) {
	t.Helper()
	return newTestSetPlaced(t, be, rt, PlacementEveryReplica, run)
}

func TestPlacementString(t *testing.T) {
	require.Equal(t, "leader", PlacementLeader.String())
	require.Equal(t, "replica", PlacementEveryReplica.String())
	require.Equal(t, "unknown", Placement(7).String())
	require.Equal(t, PlacementLeader, Placement(0), "the zero value is the leader placement")
}

func TestReplicaWorkerWaitsUntilTheFollowerIsCaughtUp(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	ws, started := newReplicaSet(t, be, rt, blockUntilCancelled)

	requireNotStarted(t, started, 100*time.Millisecond)
	calls := be.caughtUpCalls.Load()
	require.Positive(t, calls, "the supervisor keeps asking while it waits")
	// Poll interval 5 ms: a spin would ask orders of magnitude more often.
	require.Less(t, calls, int32(60), "waiting for catch-up polls, it does not spin")
	require.False(t, ws.States()[0].Running)

	be.caughtUp.Store(true)
	waitStarted(t, started)

	require.Zero(t, be.barriers.Load(), "a follower has nothing to barrier on")
	st := ws.States()[0]
	require.Equal(t, "replica", st.Placement)
	require.True(t, st.Running)
}

func TestReplicaWorkerOnALeaderPaysTheBarrierNotTheCatchUpCheck(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	be.becomeLeader()
	_, started := newReplicaSet(t, be, rt, blockUntilCancelled)

	waitStarted(t, started)
	require.EqualValues(t, 1, be.barriers.Load())
	require.Zero(t, be.caughtUpCalls.Load(), "a leader is not asked whether it has caught up")
}

func TestReplicaWorkerThatBecomesLeaderWhileWaitingUsesTheBarrier(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	_, started := newReplicaSet(t, be, rt, blockUntilCancelled)

	requireNotStarted(t, started, 50*time.Millisecond)
	be.becomeLeader()
	waitStarted(t, started)
	require.EqualValues(t, 1, be.barriers.Load())
}

func TestReplicaWorkerFollowsNoLeadership(t *testing.T) {
	be := newFakeBackend(t)
	be.caughtUp.Store(true)
	rt := newTestRuntime()
	ws, started := newReplicaSet(t, be, rt, blockUntilCancelled)

	w := waitStarted(t, started)
	since := ws.States()[0].Since

	be.becomeLeader()
	be.term.Store(2) // lost and regained between two polls
	be.loseLeadership()
	be.becomeLeader()
	be.term.Store(5)
	be.loseLeadership()
	time.Sleep(100 * time.Millisecond) // many polls

	require.NoError(t, w.ctx.Err(), "no leadership change stops a replica worker")
	requireNotStarted(t, started, 20*time.Millisecond)
	st := ws.States()[0]
	require.True(t, st.Running)
	require.Zero(t, st.Restarts)
	require.True(t, since.Equal(st.Since), "the same instance has been running throughout")
	require.Zero(t, be.barriers.Load(), "no leadership change warms a replica worker up again")
}

func TestReplicaWorkerStopsAndResumesWithTheShard(t *testing.T) {
	be := newFakeBackend(t)
	be.caughtUp.Store(true)
	rt := newTestRuntime()
	_, started := newReplicaSet(t, be, rt, blockUntilCancelled)

	w := waitStarted(t, started)
	be.phase.Store(int32(cluster.ShardState_SHARD_STATE_SPLITTING))
	requireStopCause(t, w, StopShardInactive)
	requireNotStarted(t, started, 50*time.Millisecond)

	before := be.caughtUpCalls.Load()
	be.phase.Store(int32(cluster.ShardState_SHARD_STATE_ACTIVE))
	w2 := waitStarted(t, started)
	require.Greater(t, be.caughtUpCalls.Load(), before, "a new start checks the catch-up again")

	be.frozenF.Store(true)
	requireStopCause(t, w2, StopShardInactive)
}

func TestReplicaWorkerStopsWithTheNode(t *testing.T) {
	be := newFakeBackend(t)
	be.caughtUp.Store(true)
	rt := newTestRuntime()
	ws, started := newReplicaSet(t, be, rt, blockUntilCancelled)

	w := waitStarted(t, started)
	rt.ready.Store(false)
	requireStopCause(t, w, StopNodeStopping)

	rt.ready.Store(true)
	waitStarted(t, started)

	ws.Shutdown(StopReplicaRemoved)
	require.True(t, ws.wait(2*time.Second))
}

func TestReplicaWorkerDisabledByNodeNeverStarts(t *testing.T) {
	be := newFakeBackend(t)
	be.caughtUp.Store(true)
	rt := newTestRuntime()
	rt.IsDisabled = DisabledMatcher([]string{"Core/w"})
	ws, started := newReplicaSet(t, be, rt, blockUntilCancelled)

	requireNotStarted(t, started, 100*time.Millisecond)
	require.True(t, ws.States()[0].Disabled)
	require.Zero(t, be.caughtUpCalls.Load(), "a disabled worker is not even warmed up")
}

func TestReplicaWorkerStopsWhenItsRaftStops(t *testing.T) {
	be := newFakeBackend(t)
	be.caughtUp.Store(true)
	rt := newTestRuntime()
	_, started := newReplicaSet(t, be, rt, blockUntilCancelled)

	w := waitStarted(t, started)
	be.state.Store(int32(raft.Shutdown)) // a fatal core error shut the replica down
	requireStopCause(t, w, StopReplicaFailed)
	requireNotStarted(t, started, 50*time.Millisecond)
}

func TestReplicaWorkerIsReadOnly(t *testing.T) {
	for _, leader := range []bool{false, true} {
		name := "on a follower"
		if leader {
			name = "on the leader"
		}
		t.Run(name, func(t *testing.T) {
			be := newFakeBackend(t)
			be.caughtUp.Store(true)
			if leader {
				be.becomeLeader()
			}
			rt := newTestRuntime()
			_, started := newReplicaSet(t, be, rt, blockUntilCancelled)
			w := waitStarted(t, started)

			_, err := w.host.Propose(context.Background(), []byte("x"), 0, false)
			require.ErrorIs(t, err, ErrWorkerReadOnly)
			require.Zero(t, be.enqueued(), "a replica worker never reaches raft")

			read := false
			require.NoError(t, w.host.ReadLocal(func(*slog.Logger) error { read = true; return nil }))
			require.True(t, read, "reads are what a replica worker is for")
			require.Equal(t, be.id.Replica, w.host.ReplicaId())
		})
	}
}

func TestLeaderWorkerStillProposes(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	_, started := newTestSet(t, be, rt, blockUntilCancelled)
	be.becomeLeader()
	w := waitStarted(t, started)

	data, err := w.host.Propose(context.Background(), []byte("x"), 0, false)
	require.NoError(t, err)
	require.Equal(t, "ok:x", string(data))
	require.Equal(t, be.id.Replica, w.host.ReplicaId())
}

func TestReplicaWorkerFailureRestartsOnlyThatInstance(t *testing.T) {
	be := newFakeBackend(t)
	be.caughtUp.Store(true)
	rt := newTestRuntime()
	var runs atomic.Int32
	ws, started := newReplicaSet(t, be, rt, func(ctx context.Context, _ Host) error {
		if runs.Add(1) == 1 {
			return errors.New("transient")
		}
		<-ctx.Done()
		return nil
	})

	waitStarted(t, started)
	waitStarted(t, started)
	require.Eventually(t, func() bool {
		st := ws.States()[0]
		return st.Running && st.Restarts == 1
	}, 5*time.Second, time.Millisecond)
	require.Equal(t, "transient", ws.States()[0].LastError)
}

// A worker that ignores cancellation is abandoned and replaced up to the cap, as
// for a leader worker. At the cap it is blocked on this replica, and moving
// leadership would not bring it back, so none is requested.
func TestReplicaWorkerAtTheLeakCapIsBlockedWithoutHandingOffLeadership(t *testing.T) {
	be := newFakeBackend(t)
	be.caughtUp.Store(true)
	be.becomeLeader() // a leader worker would ask to move leadership here
	rt := newTestRuntime()
	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	ws, started := newReplicaSet(t, be, rt, func(ctx context.Context, _ Host) error {
		<-gate // ignores ctx on purpose
		return nil
	})
	labels := ws.sups[0].labels

	for want := 1; want <= 2; want++ {
		waitStarted(t, started)
		be.phase.Store(int32(cluster.ShardState_SHARD_STATE_SPLITTING))
		require.Eventually(t, func() bool {
			return testutil.ToFloat64(workerLeaked.WithLabelValues(labels...)) == float64(want)
		}, 5*time.Second, 5*time.Millisecond)
		be.phase.Store(int32(cluster.ShardState_SHARD_STATE_ACTIVE))
	}

	require.Eventually(t, func() bool {
		st := ws.States()[0]
		return st.Blocked && st.LeakedInstances == 2 && !st.Running
	}, 5*time.Second, 5*time.Millisecond, "the worker says it is blocked on this replica")
	requireNotStarted(t, started, 100*time.Millisecond)
	// Wait past many polls: the first poll at the cap is where a leader worker
	// would have asked for the transfer.
	time.Sleep(200 * time.Millisecond)
	require.Zero(t, be.transfers.Load(), "leadership is not handed off for a worker that runs everywhere")
}

func TestPlacementIsAMetricLabel(t *testing.T) {
	be := newFakeBackend(t)
	rt := newTestRuntime()
	shard := &cluster.Shard{Id: "s1", State: cluster.ShardState_SHARD_STATE_ACTIVE}
	factory := func(Host) Worker { return testWorker(blockUntilCancelledFn) }
	ws := NewSet(be, "Core", shard, []Spec{
		{Name: "a", Placement: PlacementLeader, New: factory},
		{Name: "b", Placement: PlacementEveryReplica, New: factory},
	}, rt.Runtime)
	t.Cleanup(func() { ws.Shutdown(StopNodeStopping) })

	require.Len(t, ws.sups[0].labels, len(workerLabels))
	require.Equal(t, "leader", ws.sups[0].labels[len(workerLabels)-1])
	require.Equal(t, "replica", ws.sups[1].labels[len(workerLabels)-1])
}

func TestPlacementsShareOneNameSpaceAndMustBeKnown(t *testing.T) {
	factory := func(Host) Worker { return testWorker(blockUntilCancelledFn) }

	require.Error(t, ValidateSpecs([]Spec{
		{Name: "a", Placement: PlacementLeader, New: factory},
		{Name: "a", Placement: PlacementEveryReplica, New: factory},
	}), "a name is unique across placements")
	require.NoError(t, ValidateSpecs([]Spec{
		{Name: "a", Placement: PlacementLeader, New: factory},
		{Name: "b", Placement: PlacementEveryReplica, New: factory},
	}))
	require.Error(t, ValidateSpecs([]Spec{{Name: "a", Placement: Placement(9), New: factory}}))
}

// Both placements recover from the same failures the same way.
func TestPlacementsShareFailureHandling(t *testing.T) {
	for _, placement := range []Placement{PlacementLeader, PlacementEveryReplica} {
		t.Run(placement.String(), func(t *testing.T) {
			be := newFakeBackend(t)
			be.caughtUp.Store(true)
			be.becomeLeader() // makes both placements startable
			rt := newTestRuntime()
			var runs atomic.Int32
			ws, started := newTestSetPlaced(t, be, rt, placement, func(ctx context.Context, _ Host) error {
				if runs.Add(1) == 1 {
					panic("boom")
				}
				<-ctx.Done()
				return nil
			})

			waitStarted(t, started)
			waitStarted(t, started)
			require.Eventually(t, func() bool {
				st := ws.States()[0]
				return st.Running && st.Restarts == 1
			}, 5*time.Second, time.Millisecond, "a panic is contained and the worker restarted")
		})
	}
}

// The runner for deployments without Raft gives replica workers the same
// read-only host.
func TestStandaloneReplicaWorkerIsReadOnly(t *testing.T) {
	type result struct {
		replicaId string
		proposeOK error
	}
	got := make(chan result, 2)
	factory := func(host Host) Worker {
		return testWorker(func(ctx context.Context) error {
			_, err := host.Propose(ctx, []byte("x"), 0, false)
			got <- result{replicaId: host.ReplicaId(), proposeOK: err}
			<-ctx.Done()
			return nil
		})
	}

	var proposals atomic.Int32
	w := NewStandaloneWorkers(slog.New(slog.DiscardHandler))
	w.Add(StandaloneShard{
		Shard:     &cluster.Shard{Id: "s1", LowerBound: 0, UpperBound: 100},
		ReplicaId: "r1",
		Specs: []Spec{
			{Name: "everywhere", Placement: PlacementEveryReplica, New: factory},
		},
		Propose: func(context.Context, []byte, cluster.ShardKey, bool) ([]byte, error) {
			proposals.Add(1)
			return nil, nil
		},
		ReadLocal: func(fn func(*slog.Logger) error) error { return fn(slog.Default()) },
	})
	w.Start()
	t.Cleanup(w.Stop)

	select {
	case r := <-got:
		require.Equal(t, "r1", r.replicaId)
		require.ErrorIs(t, r.proposeOK, ErrWorkerReadOnly)
	case <-time.After(5 * time.Second):
		t.Fatal("standalone worker never ran")
	}
	require.Zero(t, proposals.Load())
}
