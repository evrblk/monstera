// Package workers holds the integration tests of shard leader workers: a real
// multi-node cluster on the local transport whose playground cores carry
// workers.
package workers

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
	"github.com/evrblk/monstera/internal/integration_test/testutils"
	"github.com/evrblk/monstera/transport"
	"github.com/evrblk/monstera/transport/local"
)

const (
	counterInterval = 40 * time.Millisecond
	waitLong        = 45 * time.Second
	waitShort       = 20 * time.Second
)

// specsFunc builds the workers of one replica's core.
type specsFunc func(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec

// harness is a 4-node cluster with one application "Core" of two shards, each
// replicated on the first three nodes, whose cores run the workers built by specs.
type harness struct {
	t       *testing.T
	trans   *local.LocalTransport
	cfg     *cluster.Config
	nodeIds []string
	dirs    map[string]string
	nodeCfg monstera.NodeConfig
	specs   specsFunc

	mu    sync.Mutex
	nodes map[string]*monstera.Node
	cores map[string]*testcore.InMemoryPlaygroundCore // by replica id
}

// fastNodeConfig shrinks every worker timing so tests do not wait out the
// production defaults.
func fastNodeConfig() monstera.NodeConfig {
	nc := monstera.DefaultMonsteraNodeConfig
	nc.WorkerPollInterval = 20 * time.Millisecond
	nc.WorkerStopTimeout = 300 * time.Millisecond
	nc.WorkerEnqueueTimeout = 500 * time.Millisecond
	nc.WorkerBarrierTimeout = 5 * time.Second
	nc.WorkerRestartBackoffMin = 20 * time.Millisecond
	nc.WorkerRestartBackoffMax = 200 * time.Millisecond
	nc.WorkerLogger = slog.New(slog.DiscardHandler)
	return nc
}

func newHarness(t *testing.T, specs specsFunc, tweak func(*monstera.NodeConfig)) *harness {
	t.Helper()

	cfg := cluster.CreateEmptyConfig()
	// node_4 hosts no replicas; tests that add and remove replicas use it.
	nodeIds := []string{"node_1", "node_2", "node_3", "node_4"}
	for _, id := range nodeIds {
		_, err := cfg.CreateNode(id, id)
		require.NoError(t, err)
	}
	app, err := cfg.CreateApplication("Core", "Core", 3)
	require.NoError(t, err)
	for _, bounds := range [][2]cluster.ShardKey{{0x00000000, 0x7fffffff}, {0x80000000, 0xffffffff}} {
		s, err := cfg.CreateShard(app.Name, bounds[0], bounds[1], "")
		require.NoError(t, err)
		for _, id := range nodeIds[:3] {
			_, err := cfg.CreateReplica(app.Name, s.Id, id)
			require.NoError(t, err)
		}
	}
	require.NoError(t, cfg.Validate())

	nc := fastNodeConfig()
	if tweak != nil {
		tweak(&nc)
	}

	h := &harness{
		t:       t,
		trans:   local.NewLocalTransport(),
		cfg:     cfg,
		nodeIds: nodeIds,
		dirs:    map[string]string{},
		nodeCfg: nc,
		specs:   specs,
		nodes:   map[string]*monstera.Node{},
		cores:   map[string]*testcore.InMemoryPlaygroundCore{},
	}
	t.Cleanup(func() { _ = h.trans.Close() })

	for _, id := range nodeIds {
		h.dirs[id] = t.TempDir()
		h.startNode(id)
	}
	return h
}

func (h *harness) descriptors() monstera.ApplicationCoreDescriptors {
	return monstera.ApplicationCoreDescriptors{
		"Core": {
			CoreType: monstera.CoreTypeInMemory,
			CoreFactoryFunc: func(shard *cluster.Shard, replica *cluster.Replica) monstera.ApplicationCore {
				core := testcore.NewBoundedInMemoryPlaygroundCore(shard.LowerKey().Bytes(), shard.UpperKey().Bytes())
				h.mu.Lock()
				h.cores[replica.Id] = core
				h.mu.Unlock()
				return testcore.WithWorkers(core, h.specs(core)...)
			},
		},
	}
}

// startNode starts (or restarts) a node over its durable data dir.
func (h *harness) startNode(id string) *monstera.Node {
	h.t.Helper()
	nc := h.nodeCfg
	// A restarted node needs its Raft state back: never in memory.
	if nc.RaftStore == monstera.RaftStoreInMemory {
		nc.RaftStore = monstera.RaftStoreBadgerPerNode
	}
	node := testutils.StartLocalNodeWith(h.t, h.dirs[id], id, h.cfg, h.trans, nc, h.descriptors())
	h.mu.Lock()
	h.nodes[id] = node
	h.mu.Unlock()
	h.t.Cleanup(node.Stop)
	return node
}

// stopNode stops a node and removes it from the live set.
func (h *harness) stopNode(id string) {
	h.t.Helper()
	h.mu.Lock()
	node := h.nodes[id]
	delete(h.nodes, id)
	h.mu.Unlock()
	node.Stop()
}

func (h *harness) liveNodeIds() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	ids := make([]string, 0, len(h.nodes))
	for _, id := range h.nodeIds {
		if _, ok := h.nodes[id]; ok {
			ids = append(ids, id)
		}
	}
	return ids
}

func (h *harness) shards() []*cluster.Shard {
	return h.cfg.Applications[0].Shards
}

// nodeOf returns the node a replica lives on.
func (h *harness) nodeOf(replicaId string) string {
	for _, s := range h.shards() {
		for _, r := range s.Replicas {
			if r.Id == replicaId {
				return r.NodeId
			}
		}
	}
	h.t.Fatalf("unknown replica %s", replicaId)
	return ""
}

func (h *harness) core(replicaId string) *testcore.InMemoryPlaygroundCore {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cores[replicaId]
}

// shardStates returns the observed state of one shard's replicas on live nodes.
func (h *harness) shardStates(shard *cluster.Shard) map[string]*transport.ReplicaState {
	ids := map[string]bool{}
	for _, r := range shard.Replicas {
		ids[r.Id] = true
	}
	out := map[string]*transport.ReplicaState{}
	for _, s := range testutils.AllReplicaStates(h.trans, h.liveNodeIds()) {
		if ids[s.ReplicaId] {
			out[s.ReplicaId] = s
		}
	}
	return out
}

// leader returns the replica that currently leads the shard.
func (h *harness) leader(shard *cluster.Shard) (string, bool) {
	for id, s := range h.shardStates(shard) {
		if s.RaftState == transport.RaftStateLeader {
			return id, true
		}
	}
	return "", false
}

func workerState(s *transport.ReplicaState, name string) (transport.WorkerState, bool) {
	for _, w := range s.Workers {
		if w.Name == name {
			return w, true
		}
	}
	return transport.WorkerState{}, false
}

// runningReplicas returns the replicas of the shard whose named worker is
// running.
func (h *harness) runningReplicas(shard *cluster.Shard, name string) []string {
	var out []string
	for id, s := range h.shardStates(shard) {
		if w, ok := workerState(s, name); ok && w.Running {
			out = append(out, id)
		}
	}
	return out
}

// requireRunningOnlyOnLeader waits until exactly one replica of the shard runs
// the worker and it is the Raft leader, and returns it.
func (h *harness) requireRunningOnlyOnLeader(shard *cluster.Shard, name string) string {
	h.t.Helper()
	var running string
	require.Eventually(h.t, func() bool {
		leader, ok := h.leader(shard)
		if !ok {
			return false
		}
		r := h.runningReplicas(shard, name)
		if len(r) != 1 || r[0] != leader {
			return false
		}
		running = leader
		return true
	}, waitLong, 50*time.Millisecond, "worker %q of shard %s never ran on exactly its leader", name, shard.Id)
	return running
}

// requireCounterGrows waits for the shard's counter, as held by the replica, to
// grow by at least delta.
func (h *harness) requireCounterGrows(shard *cluster.Shard, replicaId string, delta int) {
	h.t.Helper()
	start := testcore.CounterValue(h.core(replicaId), shard)
	require.Eventually(h.t, func() bool {
		return testcore.CounterValue(h.core(replicaId), shard) >= start+delta
	}, waitShort, 20*time.Millisecond, "counter of shard %s did not grow by %d from %d", shard.Id, delta, start)
}

// pushConfig installs cfg on every live node.
func (h *harness) pushConfig(cfg *cluster.Config) {
	h.t.Helper()
	for _, id := range h.liveNodeIds() {
		h.mu.Lock()
		node := h.nodes[id]
		h.mu.Unlock()
		require.NoError(h.t, node.UpdateClusterConfig(context.Background(), cfg))
	}
	h.cfg = cfg
}

// transferLeadership asks the shard's leader to hand leadership over and waits
// until another replica leads.
func (h *harness) transferLeadership(shard *cluster.Shard) string {
	h.t.Helper()
	old, ok := h.leader(shard)
	require.True(h.t, ok)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(h.t, h.trans.LeadershipTransfer(ctx, h.nodeOf(old), old))

	var now string
	require.Eventually(h.t, func() bool {
		l, ok := h.leader(shard)
		if !ok || l == old {
			return false
		}
		now = l
		return true
	}, waitLong, 50*time.Millisecond)
	return now
}

func counterSpecs(core *testcore.InMemoryPlaygroundCore) []monstera.ShardWorkerSpec {
	return []monstera.ShardWorkerSpec{testcore.CounterSpec("counter", core, counterInterval)}
}

// removeLeaderReplica adds a fourth replica to the shard, so that removing one
// leaves three, then removes the replica `leader` from the shard. The removal is
// applied on that replica's node first, and the time that apply took is returned;
// the other nodes follow, and the call returns once the shard has elected a new
// leader.
func (h *harness) removeLeaderReplica(shard *cluster.Shard, leader string) time.Duration {
	h.t.Helper()

	grown := proto.Clone(h.cfg).(*cluster.Config)
	_, err := grown.AddReplica("Core", shard.Id, "replica_extra", "node_4")
	require.NoError(h.t, err)
	grown.IncrementVersion()
	h.pushConfig(grown)
	require.Eventually(h.t, func() bool { return len(h.shardStates(h.cfg.Applications[0].Shards[0])) == 4 },
		waitLong, 50*time.Millisecond)

	shrunk := proto.Clone(h.cfg).(*cluster.Config)
	for _, s := range shrunk.Applications[0].Shards {
		if s.Id != shard.Id {
			continue
		}
		kept := s.Replicas[:0]
		for _, r := range s.Replicas {
			if r.Id != leader {
				kept = append(kept, r)
			}
		}
		s.Replicas = kept
	}
	shrunk.IncrementVersion()
	require.NoError(h.t, shrunk.Validate())

	victim := h.nodeOf(leader)
	h.mu.Lock()
	node := h.nodes[victim]
	h.mu.Unlock()
	start := time.Now()
	require.NoError(h.t, node.UpdateClusterConfig(context.Background(), shrunk))
	elapsed := time.Since(start)

	for _, id := range h.liveNodeIds() {
		if id == victim {
			continue
		}
		h.mu.Lock()
		n := h.nodes[id]
		h.mu.Unlock()
		require.NoError(h.t, n.UpdateClusterConfig(context.Background(), shrunk))
	}
	h.cfg = shrunk
	require.Eventually(h.t, func() bool {
		l, ok := h.leader(h.cfg.Applications[0].Shards[0])
		return ok && l != leader
	}, waitLong, 50*time.Millisecond, "the shard never elected a new leader")
	return elapsed
}
