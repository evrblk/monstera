package split

import (
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
	"github.com/evrblk/monstera/internal/integration_test/testutils"
	"github.com/evrblk/monstera/transport/grpc"
)

// workerCores builds in-memory playground cores that run a counter worker (on the
// leader) and an observer worker (on every replica), and remembers each replica's
// core so a test can read the counter it holds.
type workerCores struct {
	mu    sync.Mutex
	cores map[string]*testcore.InMemoryPlaygroundCore
}

func (w *workerCores) descriptors() monstera.ApplicationCoreDescriptors {
	return monstera.ApplicationCoreDescriptors{
		"Core": {
			CoreType: monstera.CoreTypeInMemory,
			CoreFactoryFunc: func(shard *cluster.Shard, replica *cluster.Replica) monstera.ApplicationCore {
				core := testcore.NewBoundedInMemoryPlaygroundCore(shard.LowerKey().Bytes(), shard.UpperKey().Bytes())
				w.mu.Lock()
				if w.cores == nil {
					w.cores = map[string]*testcore.InMemoryPlaygroundCore{}
				}
				w.cores[replica.Id] = core
				w.mu.Unlock()
				return testcore.WithWorkers(core,
					testcore.CounterSpec("counter", core, 40*time.Millisecond),
					testcore.ObserverSpec("observer", core, 40*time.Millisecond, nil))
			},
		},
	}
}

func (w *workerCores) counter(replicaId string, shard *cluster.Shard) int {
	w.mu.Lock()
	core := w.cores[replicaId]
	w.mu.Unlock()
	if core == nil {
		return 0
	}
	return testcore.CounterValue(core, shard)
}

func workerNodeConfig() monstera.NodeConfig {
	nc := testutils.InMemoryNodeConfig()
	nc.WorkerPollInterval = 20 * time.Millisecond
	nc.WorkerStopTimeout = 300 * time.Millisecond
	nc.WorkerEnqueueTimeout = 500 * time.Millisecond
	nc.WorkerRestartBackoffMin = 20 * time.Millisecond
	nc.WorkerRestartBackoffMax = 200 * time.Millisecond
	nc.WorkerLogger = slog.New(slog.DiscardHandler)
	return nc
}

// runningCounterReplicas returns the replicas among ids whose counter worker is
// running, and the replicas among ids that report any worker at all.
func runningCounterReplicas(admin *grpc.AdminClient, addrs []string, ids map[string]bool) (running, reporting []string) {
	return runningWorkerReplicas(admin, addrs, ids, "counter")
}

// runningWorkerReplicas returns the replicas among ids whose worker called name is
// running, and the replicas among ids that report any worker at all.
func runningWorkerReplicas(admin *grpc.AdminClient, addrs []string, ids map[string]bool, name string) (running, reporting []string) {
	for _, addr := range addrs {
		states, err := testutils.ListReplicaStates(admin, addr)
		if err != nil {
			continue
		}
		for id, s := range states {
			if !ids[id] {
				continue
			}
			if len(s.Workers) > 0 {
				reporting = append(reporting, id)
			}
			for _, w := range s.Workers {
				if w.Name == name && w.Running {
					running = append(running, id)
				}
			}
		}
	}
	return running, reporting
}

func replicaIdSet(shardIds ...string) map[string]bool {
	ids := map[string]bool{}
	for _, shardId := range shardIds {
		for _, r := range replicasFor(shardId) {
			ids[r.Id] = true
		}
	}
	return ids
}

// TestSplitStopsParentWorkerAndStartsChildWorkers walks one split by hand and
// checks the workers at every phase: the parent's worker runs while the shard is
// active, stops when the split is declared and stays stopped while the parent is
// SPLITTING (so no worker proposal is ever stamped for the split), the dormant
// children run no worker while they seed, and once the flip promotes the
// children each runs exactly one worker on its leader while the retired parent
// runs none. A replica worker follows the same phases on every replica instead of
// on the leader only.
func TestSplitStopsParentWorkerAndStartsChildWorkers(t *testing.T) {
	var addrs [3]string
	copy(addrs[:], testutils.FreeAddrs(t, 3))

	admin := grpc.NewAdminClient()
	t.Cleanup(func() { _ = admin.Close() })
	cl := testutils.NewGrpcCluster(t)

	v1 := splitTestConfig(addrs, 1)
	require.NoError(t, v1.Validate())

	cores := &workerCores{}
	ids := []string{"node_1", "node_2", "node_3"}
	for i := range ids {
		cl.StartNode(t, workerNodeConfig(), addrs[i], cores.descriptors())
	}
	testutils.BootstrapNodes(t, admin, addrs[:], ids, v1)
	testutils.RequireLeader(t, admin, addrs[:], parentReplicaIds())

	parentIds := replicaIdSet(parentShard)
	childIds := replicaIdSet(child1Shard, child2Shard)
	parent, err := v1.GetShard(parentShard)
	require.NoError(t, err)

	// The parent's worker runs on exactly one replica, its leader, and works.
	var leaderId string
	require.Eventually(t, func() bool {
		running, _ := runningCounterReplicas(admin, addrs[:], parentIds)
		if len(running) != 1 {
			return false
		}
		leaderId = running[0]
		return true
	}, 30*time.Second, 50*time.Millisecond, "the parent's worker never ran on exactly one replica")
	start := cores.counter(leaderId, parent)
	require.Eventually(t, func() bool { return cores.counter(leaderId, parent) >= start+3 },
		15*time.Second, 20*time.Millisecond, "the parent's worker does not make progress")

	// The parent's replica worker runs on every one of its replicas, the leader's
	// included.
	require.Eventually(t, func() bool {
		running, _ := runningWorkerReplicas(admin, addrs[:], parentIds, "observer")
		return len(running) == len(parentIds)
	}, 30*time.Second, 50*time.Millisecond, "the parent's observer never ran on every replica")

	// Declare the split: the parent's workers, of both kinds, stop everywhere and
	// stay stopped.
	testutils.PushConfig(t, admin, addrs[:], splitTestConfig(addrs, 2))
	require.Eventually(t, func() bool {
		running, _ := runningCounterReplicas(admin, addrs[:], parentIds)
		observers, _ := runningWorkerReplicas(admin, addrs[:], parentIds, "observer")
		return len(running) == 0 && len(observers) == 0
	}, 10*time.Second, 20*time.Millisecond, "the parent's workers kept running while SPLITTING")

	// The dormant children are being seeded: no worker, and not even a worker
	// entry, exists for them yet.
	requireSeedingVisible(t, admin, addrs[:])
	running, reporting := runningCounterReplicas(admin, addrs[:], childIds)
	require.Empty(t, running)
	require.Empty(t, reporting)

	frozenAt := cores.counter(leaderId, parent)
	testutils.PushConfig(t, admin, addrs[:], splitTestConfig(addrs, 3))
	time.Sleep(time.Second)
	running, _ = runningCounterReplicas(admin, addrs[:], parentIds)
	require.Empty(t, running, "a config bump must not restart the parent's worker")
	observers, _ := runningWorkerReplicas(admin, addrs[:], parentIds, "observer")
	require.Empty(t, observers, "a config bump must not restart the parent's replica worker")
	require.Equal(t, frozenAt, cores.counter(leaderId, parent), "the parent's counter moved while it was SPLITTING")

	// Seeding only reports progress as parent entries are copied, so an idle
	// parent never looks seeded. One client write to the still-serving SPLITTING
	// parent moves it, exactly as the writers of the other split tests do.
	writeKey(t, testutils.NewPlaygroundStub(v1), newWrittenSet(), 1_000_000)

	// Flip: seeded children become serving replicas and their workers start.
	requireSeededTo(t, admin, addrs[:], parentCommitIndex(t, admin, addrs[:]))
	testutils.PushConfig(t, admin, addrs[:], splitTestConfig(addrs, 4))

	for _, child := range []string{child1Shard, child2Shard} {
		childSet := replicaIdSet(child)
		shard, err := splitTestConfig(addrs, 4).GetShard(child)
		require.NoError(t, err)

		var runningChild string
		require.Eventually(t, func() bool {
			running, _ := runningCounterReplicas(admin, addrs[:], childSet)
			if len(running) != 1 {
				return false
			}
			runningChild = running[0]
			return true
		}, 45*time.Second, 50*time.Millisecond, fmt.Sprintf("child %s never ran exactly one worker", child))

		before := cores.counter(runningChild, shard)
		require.Eventually(t, func() bool { return cores.counter(runningChild, shard) >= before+3 },
			15*time.Second, 20*time.Millisecond, "child %s's worker does not make progress", child)

		// Each child's replica worker runs on every replica of the child.
		require.Eventually(t, func() bool {
			observers, _ := runningWorkerReplicas(admin, addrs[:], childSet, "observer")
			return len(observers) == len(childSet)
		}, 45*time.Second, 50*time.Millisecond, fmt.Sprintf("child %s's observer never ran on every replica", child))
	}

	// The retired parent runs nothing.
	running, _ = runningCounterReplicas(admin, addrs[:], parentIds)
	require.Empty(t, running)
	observers, _ = runningWorkerReplicas(admin, addrs[:], parentIds, "observer")
	require.Empty(t, observers)
}
