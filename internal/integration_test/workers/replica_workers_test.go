package workers

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
)

// counterAndObserverSpecs registers the leader worker that makes the counter grow
// and a replica worker that reads it on every replica.
func counterAndObserverSpecs(rec *testcore.ObserverRecord) specsFunc {
	return func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
		return []monstera.ShardWorkerSpec{
			testcore.CounterSpec("counter", core, counterInterval),
			testcore.ObserverSpec("observer", core, counterInterval, rec),
		}
	}
}

// requireRunningOnEveryReplica waits until the named worker runs on every replica
// of the shard that live nodes report, and returns their ids.
func (h *harness) requireRunningOnEveryReplica(shard *cluster.Shard, name string) []string {
	h.t.Helper()
	var running []string
	require.Eventually(h.t, func() bool {
		states := h.shardStates(shard)
		if len(states) == 0 {
			return false
		}
		running = running[:0]
		for id, s := range states {
			w, ok := workerState(s, name)
			if !ok || !w.Running {
				return false
			}
			running = append(running, id)
		}
		return true
	}, waitLong, 50*time.Millisecond, "worker %q of shard %s never ran on every replica", name, shard.Id)
	return running
}

// followersOf returns the replicas of the shard that do not lead it.
func (h *harness) followersOf(shard *cluster.Shard) []string {
	h.t.Helper()
	leader, ok := h.leader(shard)
	require.True(h.t, ok)
	var out []string
	for id := range h.shardStates(shard) {
		if id != leader {
			out = append(out, id)
		}
	}
	return out
}

// A replica worker runs on every replica of every shard, the leader included,
// next to the shard's leader worker, which still runs on one. Each replica's
// worker reads its own replica's state, and every replica reports its placement.
func TestReplicaWorkerRunsOnEveryReplica(t *testing.T) {
	rec := testcore.NewObserverRecord()
	h := newHarness(t, counterAndObserverSpecs(rec), nil)

	for _, shard := range h.shards() {
		replicas := h.requireRunningOnEveryReplica(shard, "observer")
		require.Len(t, replicas, 3)
		leader := h.requireRunningOnlyOnLeader(shard, "counter")

		for id, s := range h.shardStates(shard) {
			observer, ok := workerState(s, "observer")
			require.True(t, ok)
			require.Equal(t, "replica", observer.Placement)
			counter, ok := workerState(s, "counter")
			require.True(t, ok)
			require.Equal(t, "leader", counter.Placement)
			require.Equal(t, id == leader, counter.Running)
		}

		// Every replica's observer sees the leader worker's writes in its own copy.
		for _, id := range replicas {
			id := id
			require.Eventually(t, func() bool { return rec.Last(id) >= 5 }, waitShort, 20*time.Millisecond,
				"the observer of replica %s does not see the counter grow", id)
		}
	}
}

// A replica worker cannot propose, on any replica: the leader's included.
func TestReplicaWorkerCannotPropose(t *testing.T) {
	var mu sync.Mutex
	errs := map[string]error{}
	specs := func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
		return []monstera.ShardWorkerSpec{{
			Name:      "proposer",
			Placement: monstera.PlacementEveryReplica,
			New: func(host monstera.WorkerHost) monstera.ShardWorker {
				return workerFunc(func(ctx context.Context) error {
					_, err := host.Propose(ctx, []byte("x"), 0, false)
					mu.Lock()
					errs[host.ReplicaId()] = err
					mu.Unlock()
					<-ctx.Done()
					return nil
				})
			},
		}}
	}
	h := newHarness(t, specs, nil)

	shard := h.shards()[0]
	replicas := h.requireRunningOnEveryReplica(shard, "proposer")
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(errs) >= 3
	}, waitShort, 20*time.Millisecond)

	leader, ok := h.leader(shard)
	require.True(t, ok)
	require.Contains(t, replicas, leader)
	mu.Lock()
	defer mu.Unlock()
	for _, id := range replicas {
		require.ErrorIs(t, errs[id], monstera.ErrWorkerReadOnly, "replica %s (leader: %v)", id, id == leader)
	}
}

// A replica worker built on RunEvery that proposes is misplaced, and retrying
// cannot help: it ends with the error and is restarted with backoff, on every
// replica, with the reason in the replica's worker state, while the shard and its
// leader worker are unaffected.
func TestReplicaWorkerThatProposesIsEndedNotLeftFailing(t *testing.T) {
	specs := func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
		return []monstera.ShardWorkerSpec{
			{
				Name:      "misplaced",
				Placement: monstera.PlacementEveryReplica,
				New: func(host monstera.WorkerHost) monstera.ShardWorker {
					return monstera.RunEvery(20*time.Millisecond, time.Second, func(ctx context.Context) error {
						_, err := host.Propose(ctx, []byte("x"), 0, false)
						return err
					})
				},
			},
			testcore.CounterSpec("counter", core, counterInterval),
		}
	}
	h := newHarness(t, specs, nil)
	shard := h.shards()[0]

	leader := h.requireRunningOnlyOnLeader(shard, "counter")
	require.Eventually(t, func() bool {
		states := h.shardStates(shard)
		if len(states) != 3 {
			return false
		}
		for _, s := range states {
			w, ok := workerState(s, "misplaced")
			if !ok || w.Restarts < 2 || w.ConsecutiveFailures == 0 || !strings.Contains(w.LastError, "read-only") {
				return false
			}
		}
		return true
	}, waitLong, 50*time.Millisecond, "a misplaced replica worker must end and be restarted on every replica, saying why")

	h.requireCounterGrows(shard, leader, 3)
	l, ok := h.leader(shard)
	require.True(t, ok)
	require.Equal(t, leader, l, "a failing replica worker never moves leadership")
}

// A failover starts and stops nothing for a replica worker: its instances keep
// running through a leadership transfer and through the loss of the leader's
// node, never restarting, while the leader worker moves.
func TestReplicaWorkerSurvivesFailover(t *testing.T) {
	rec := testcore.NewObserverRecord()
	h := newHarness(t, counterAndObserverSpecs(rec), nil)
	shard := h.shards()[0]

	replicas := h.requireRunningOnEveryReplica(shard, "observer")
	since := map[string]time.Time{}
	for id, s := range h.shardStates(shard) {
		w, _ := workerState(s, "observer")
		since[id] = w.Since
	}

	requireUntouched := func(alive []string) {
		t.Helper()
		for _, id := range alive {
			w, ok := workerState(h.shardStates(shard)[id], "observer")
			require.True(t, ok)
			require.True(t, w.Running, "replica %s", id)
			require.Zero(t, w.Restarts, "replica %s", id)
			require.True(t, since[id].Equal(w.Since), "replica %s: the instance was replaced", id)
			require.Equal(t, 1, rec.Starts(id), "replica %s built a second instance", id)
		}
	}

	moved := h.transferLeadership(shard)
	require.Equal(t, moved, h.requireRunningOnlyOnLeader(shard, "counter"), "the leader worker follows leadership")
	time.Sleep(500 * time.Millisecond)
	requireUntouched(replicas)

	// Kill the new leader's node: the other two replicas never notice.
	victim := h.nodeOf(moved)
	h.stopNode(victim)
	var alive []string
	for _, id := range replicas {
		if h.nodeOf(id) != victim {
			alive = append(alive, id)
		}
	}
	require.Eventually(t, func() bool {
		l, ok := h.leader(shard)
		return ok && h.nodeOf(l) != victim
	}, waitLong, 50*time.Millisecond)
	next := h.requireRunningOnlyOnLeader(shard, "counter")
	h.requireCounterGrows(shard, next, 3)
	requireUntouched(alive)

	for _, id := range alive {
		before := rec.Reads(id)
		require.Eventually(t, func() bool { return rec.Reads(id) >= before+3 }, waitShort, 20*time.Millisecond,
			"the observer of replica %s stopped reading", id)
	}
}

// A follower that restarts starts its replica worker only once it has caught up,
// so the worker's first read is never an empty core: the follower's in-memory core
// is rebuilt from the log, and everything committed before the restart is in it.
func TestReplicaWorkerStartsAfterTheFollowerCaughtUp(t *testing.T) {
	rec := testcore.NewObserverRecord()
	h := newHarness(t, counterAndObserverSpecs(rec), nil)
	shard := h.shards()[0]

	leader := h.requireRunningOnlyOnLeader(shard, "counter")
	h.requireRunningOnEveryReplica(shard, "observer")
	followers := h.followersOf(shard)
	require.NotEmpty(t, followers)
	victim := followers[0]
	victimNode := h.nodeOf(victim)

	h.requireCounterGrows(shard, leader, 10)

	// The follower is down while the shard keeps committing, so what it must have
	// applied before its worker starts is at least the counter when it went down.
	h.stopNode(victimNode)
	leader = h.requireRunningOnlyOnLeader(shard, "counter")
	h.requireCounterGrows(shard, leader, 10)
	committed := testcore.CounterValue(h.core(leader), shard)
	require.Positive(t, committed)
	startsBefore := rec.Starts(victim)

	h.startNode(victimNode)
	h.requireRunningOnEveryReplica(shard, "observer")

	require.Eventually(t, func() bool { return rec.Starts(victim) > startsBefore }, waitShort, 20*time.Millisecond)
	require.Eventually(t, func() bool { return len(rec.FirstReads(victim)) == rec.Starts(victim) }, waitShort, 20*time.Millisecond)
	firsts := rec.FirstReads(victim)
	require.GreaterOrEqual(t, firsts[len(firsts)-1], committed,
		"the restarted follower's worker started reading before the replica caught up (first read %v, committed %d)", firsts, committed)
}

// A replica added to a shard gets its worker only once it has caught up: the
// first read of the worker on the new replica sees what the shard had committed
// before the replica joined.
func TestReplicaWorkerOnANewReplicaStartsAfterCatchUp(t *testing.T) {
	rec := testcore.NewObserverRecord()
	h := newHarness(t, counterAndObserverSpecs(rec), nil)
	shard := h.shards()[0]

	leader := h.requireRunningOnlyOnLeader(shard, "counter")
	h.requireCounterGrows(shard, leader, 10)
	committed := testcore.CounterValue(h.core(leader), shard)
	require.Positive(t, committed)

	grown := proto.Clone(h.cfg).(*cluster.Config)
	_, err := grown.AddReplica("Core", shard.Id, "replica_extra", "node_4")
	require.NoError(t, err)
	grown.IncrementVersion()
	h.pushConfig(grown)

	require.Eventually(t, func() bool {
		s, ok := h.shardStates(h.shards()[0])["replica_extra"]
		if !ok {
			return false
		}
		w, ok := workerState(s, "observer")
		return ok && w.Running
	}, waitLong, 50*time.Millisecond, "the new replica's worker never ran")

	// Running is reported when the instance starts; its first tick follows after a
	// short random delay.
	require.Eventually(t, func() bool { return len(rec.FirstReads("replica_extra")) > 0 },
		waitShort, 20*time.Millisecond)
	firsts := rec.FirstReads("replica_extra")
	require.GreaterOrEqual(t, firsts[0], committed,
		"the worker on the new replica started before the replica caught up (first read %v, committed %d)", firsts, committed)
}

// Disabling a replica worker on one node keeps it from running there alone: the
// shard's other replicas keep running it, and the node reports it disabled.
func TestReplicaWorkerCanBeDisabledOnOneNode(t *testing.T) {
	rec := testcore.NewObserverRecord()
	h := newHarness(t, counterAndObserverSpecs(rec), nil)
	shard := h.shards()[0]
	h.requireRunningOnEveryReplica(shard, "observer")

	// Restart node_3 with the observer disabled.
	h.stopNode("node_3")
	h.nodeCfg.DisabledShardWorkers = []string{"Core/observer"}
	h.startNode("node_3")

	require.Eventually(t, func() bool {
		states := h.shardStates(shard)
		if len(states) != 3 {
			return false
		}
		for id, s := range states {
			w, ok := workerState(s, "observer")
			if !ok {
				return false
			}
			if h.nodeOf(id) == "node_3" {
				if !w.Disabled || w.Running {
					return false
				}
			} else if w.Disabled || !w.Running {
				return false
			}
		}
		return true
	}, waitLong, 50*time.Millisecond, "only node_3 should have the worker disabled")

	// The leader worker is unaffected on every node.
	h.requireRunningOnlyOnLeader(shard, "counter")
}

// Removing a replica whose replica worker is in a core read that never returns
// does not hold up the config apply, as for a leader worker.
func TestReplicaWorkerRemovalDoesNotWaitForAStuckRead(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	specs := func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
		return []monstera.ShardWorkerSpec{
			{
				Name:      "stuckread",
				Placement: monstera.PlacementEveryReplica,
				New: func(host monstera.WorkerHost) monstera.ShardWorker {
					return workerFunc(func(ctx context.Context) error {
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
	t.Cleanup(func() { once.Do(func() { close(release) }) })

	shard, other := h.shards()[0], h.shards()[1]
	h.requireRunningOnEveryReplica(shard, "stuckread")
	leader := h.requireRunningOnlyOnLeader(shard, "counter")
	otherLeader := h.requireRunningOnlyOnLeader(other, "counter")

	elapsed := h.removeLeaderReplica(shard, leader)
	require.Less(t, elapsed, 3*time.Second, "the config apply waited for a read that never returns")

	h.requireCounterGrows(other, otherLeader, 3)
}
