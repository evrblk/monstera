package workers

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
)

// A worker runs on the leader of its shard and nowhere else, one per shard, and
// follows leadership: a crashed leader node and a leadership transfer both move
// it, and the shard's counter keeps growing across the move.
func TestWorkerFollowsLeadership(t *testing.T) {
	h := newHarness(t, counterSpecs, nil)

	// Steady state: exactly one running worker per shard, on its leader.
	leaders := map[string]string{}
	for _, shard := range h.shards() {
		leaders[shard.Id] = h.requireRunningOnlyOnLeader(shard, "counter")
	}
	for _, shard := range h.shards() {
		h.requireCounterGrows(shard, leaders[shard.Id], 3)
	}

	// Leadership transfer moves the worker.
	first := h.shards()[0]
	moved := h.transferLeadership(first)
	require.NotEqual(t, leaders[first.Id], moved)
	require.Equal(t, moved, h.requireRunningOnlyOnLeader(first, "counter"))
	h.requireCounterGrows(first, moved, 3)

	// Killing the leader's node moves it too; the other shard is unaffected.
	victim := h.nodeOf(moved)
	h.stopNode(victim)
	var next string
	require.Eventually(t, func() bool {
		l, ok := h.leader(first)
		if !ok || h.nodeOf(l) == victim {
			return false
		}
		next = l
		return true
	}, waitLong, 50*time.Millisecond)
	require.Equal(t, next, h.requireRunningOnlyOnLeader(first, "counter"))
	h.requireCounterGrows(first, next, 3)
}

// A worker that panics or returns an error is restarted with backoff and takes
// neither the node nor the shard's leadership down.
func TestWorkerFailureIsContained(t *testing.T) {
	// Failures are counted per shard, so each shard's leader worker fails exactly
	// twice before it settles.
	var starts sync.Map // shard id -> *atomic.Int32
	specs := func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
		return []monstera.ShardWorkerSpec{{
			Name: "flaky",
			New: func(host monstera.WorkerHost) monstera.ShardWorker {
				counter, _ := starts.LoadOrStore(host.Shard().Id, new(atomic.Int32))
				return workerFunc(func(ctx context.Context) error {
					switch counter.(*atomic.Int32).Add(1) {
					case 1:
						panic("first run panics")
					case 2:
						return errors.New("second run fails")
					}
					<-ctx.Done()
					return nil
				})
			},
		}}
	}
	h := newHarness(t, specs, nil)

	shard := h.shards()[0]
	leader := h.requireRunningOnlyOnLeader(shard, "flaky")

	state := h.shardStates(shard)[leader]
	w, ok := workerState(state, "flaky")
	require.True(t, ok)
	require.True(t, w.Running)
	require.GreaterOrEqual(t, w.Restarts, 2)
	require.NotEmpty(t, w.LastError)

	l, ok := h.leader(shard)
	require.True(t, ok)
	require.Equal(t, leader, l, "a failing worker never moves leadership")
}

// A worker whose every tick fails keeps running: it is surfaced through its
// consecutive failure count, not restarted.
func TestWorkerFailingEveryTickIsNotRestarted(t *testing.T) {
	specs := func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
		return []monstera.ShardWorkerSpec{{
			Name: "failing",
			New: func(host monstera.WorkerHost) monstera.ShardWorker {
				return monstera.RunEvery(20*time.Millisecond, time.Second, func(ctx context.Context) error {
					return errors.New("always fails")
				})
			},
		}}
	}
	h := newHarness(t, specs, nil)

	shard := h.shards()[0]
	leader := h.requireRunningOnlyOnLeader(shard, "failing")
	require.Eventually(t, func() bool {
		w, ok := workerState(h.shardStates(shard)[leader], "failing")
		return ok && w.Running && w.ConsecutiveFailures >= 5 && w.LastError == "always fails"
	}, waitShort, 20*time.Millisecond)

	w, _ := workerState(h.shardStates(shard)[leader], "failing")
	require.Zero(t, w.Restarts, "failing ticks are surfaced, not restarted")
}

// A worker that ignores cancellation neither blocks the node's shutdown nor the
// takeover by another leader.
func TestStuckWorkerDoesNotBlockStopOrFailover(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	specs := func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
		return []monstera.ShardWorkerSpec{
			{
				Name: "stuck",
				New: func(host monstera.WorkerHost) monstera.ShardWorker {
					return workerFunc(func(ctx context.Context) error {
						<-release // ignores ctx on purpose
						return nil
					})
				},
			},
			testcore.CounterSpec("counter", core, counterInterval),
		}
	}
	h := newHarness(t, specs, nil)

	shard := h.shards()[0]
	leader := h.requireRunningOnlyOnLeader(shard, "stuck")
	h.requireRunningOnlyOnLeader(shard, "counter")

	// Moving leadership away from the stuck worker: its worker is abandoned, the
	// shard's well-behaved worker follows the new leader.
	moved := h.transferLeadership(shard)
	require.NotEqual(t, leader, moved)
	h.requireRunningOnlyOnLeader(shard, "counter")
	h.requireCounterGrows(shard, moved, 3)

	// Stopping the node that hosts stuck workers completes in bounded time.
	start := time.Now()
	h.stopNode(h.nodeOf(moved))
	require.Less(t, time.Since(start), 15*time.Second, "Node.Stop must not wait for a worker that ignores cancellation")
}

// A node that stops while its workers are proposing neither hangs nor panics.
func TestNodeStopWhileWorkersAreProposing(t *testing.T) {
	h := newHarness(t, counterSpecs, nil)
	for _, shard := range h.shards() {
		h.requireRunningOnlyOnLeader(shard, "counter")
	}

	done := make(chan struct{})
	go func() {
		for _, id := range h.liveNodeIds() {
			h.stopNode(id)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("stopping nodes with busy workers hung")
	}
}

// DisabledShardWorkers keeps a worker from ever running on a node that disables
// it, and the node reports the worker as disabled.
func TestDisabledShardWorkers(t *testing.T) {
	h := newHarness(t, counterSpecs, func(nc *monstera.NodeConfig) {
		nc.DisabledShardWorkers = []string{"Core/counter"}
	})
	shard := h.shards()[0]

	// Every node has it disabled, so it must never run anywhere.
	require.Eventually(t, func() bool {
		_, ok := h.leader(shard)
		return ok
	}, waitLong, 50*time.Millisecond)
	time.Sleep(500 * time.Millisecond)
	require.Empty(t, h.runningReplicas(shard, "counter"))
	for _, s := range h.shardStates(shard) {
		w, ok := workerState(s, "counter")
		require.True(t, ok)
		require.True(t, w.Disabled)
	}
}

type workerFunc func(ctx context.Context) error

func (f workerFunc) Run(ctx context.Context) error { return f(ctx) }

// Removing the replica that hosts a stuck worker neither waits for the worker
// nor stalls the node: the config apply returns at once, the shard's other
// replicas take over, and the node keeps serving its other shard.
func TestReplicaRemovalDoesNotWaitForAStuckWorker(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	specs := func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
		return []monstera.ShardWorkerSpec{
			{
				Name: "stuck",
				New: func(host monstera.WorkerHost) monstera.ShardWorker {
					return workerFunc(func(ctx context.Context) error {
						<-release // ignores ctx on purpose
						return nil
					})
				},
			},
			testcore.CounterSpec("counter", core, counterInterval),
		}
	}
	h := newHarness(t, specs, nil)

	shard, other := h.shards()[0], h.shards()[1]
	leader := h.requireRunningOnlyOnLeader(shard, "stuck")
	h.requireRunningOnlyOnLeader(shard, "counter")
	otherLeader := h.requireRunningOnlyOnLeader(other, "counter")

	elapsed := h.removeLeaderReplica(shard, leader)
	require.Less(t, elapsed, 2*time.Second, "a config apply must not wait for a worker that ignores cancellation")

	// The same node's other shard is unaffected and its worker keeps going.
	h.requireCounterGrows(other, otherLeader, 3)
}

// Removing a replica whose core has a read in flight must not hold the node lock
// for the read: a worker (or a client) read function that never returns can
// delay the core's close, but not the config apply or the node's other shards.
// The stop timeout is long here, so waiting for the read would be obvious.
func TestReplicaRemovalDoesNotWaitForAStuckRead(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	specs := func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
		return []monstera.ShardWorkerSpec{
			{
				Name: "stuckread",
				New: func(host monstera.WorkerHost) monstera.ShardWorker {
					return workerFunc(func(ctx context.Context) error {
						// A core read that never returns: it holds the core's read lock.
						return host.ReadLocal(func(*slog.Logger) error {
							<-release
							return nil
						})
					})
				},
			},
			testcore.CounterSpec("counter", core, counterInterval),
		}
	}
	h := newHarness(t, specs, func(nc *monstera.NodeConfig) { nc.WorkerStopTimeout = 10 * time.Second })
	// Registered after the nodes, so it runs before they stop.
	t.Cleanup(func() { once.Do(func() { close(release) }) })

	shard, other := h.shards()[0], h.shards()[1]
	leader := h.requireRunningOnlyOnLeader(shard, "stuckread")
	h.requireRunningOnlyOnLeader(shard, "counter")
	otherLeader := h.requireRunningOnlyOnLeader(other, "counter")

	elapsed := h.removeLeaderReplica(shard, leader)
	require.Less(t, elapsed, 3*time.Second, "the config apply waited for a read that never returns")

	h.requireCounterGrows(other, otherLeader, 3)
}
