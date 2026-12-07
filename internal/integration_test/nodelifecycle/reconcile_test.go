package nodelifecycle

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
	"github.com/evrblk/monstera/internal/integration_test/testutils"
	"github.com/evrblk/monstera/transport/local"
)

// TestReconcileAddAndRemoveReplica checks that applying a config that adds a
// replica makes the node create it and the shard leader add it as a voter and let
// it catch up; applying a config that removes it tears it down and shrinks the
// Raft group. Driven directly through Node.UpdateClusterConfig over the local
// transport.
func TestReconcileAddAndRemoveReplica(t *testing.T) {
	t.Run("shared in-memory raft store", func(t *testing.T) {
		testReconcileAddAndRemoveReplica(t, monstera.RaftStoreInMemory)
	})
	// With a Raft store per replica, creating a replica creates its store dir and
	// removing the replica deletes it.
	t.Run("raft store per replica", func(t *testing.T) {
		testReconcileAddAndRemoveReplica(t, monstera.RaftStoreBadgerPerReplica)
	})
	t.Run("raft wal", func(t *testing.T) {
		testReconcileAddAndRemoveReplica(t, monstera.RaftStoreRaftWal)
	})
}

func testReconcileAddAndRemoveReplica(t *testing.T, raftStore monstera.RaftStoreType) {
	perReplicaStores := raftStore == monstera.RaftStoreBadgerPerReplica || raftStore == monstera.RaftStoreRaftWal
	// 4 nodes; one shard with 3 replicas on node_1/2/3. node_4 hosts nothing yet.
	config := testutils.SingleShardLocalConfig(t, 4, 3)
	shardId := config.Applications[0].Shards[0].Id

	trans := local.NewLocalTransport()
	t.Cleanup(func() { _ = trans.Close() })

	// The per-replica layouts are checked on disk; the shared one stays in memory.
	nodeConfig := monstera.DefaultMonsteraNodeConfig
	nodeConfig.RaftStore = raftStore

	nodes := map[string]*monstera.Node{}
	baseDirs := map[string]string{}
	for _, n := range config.Nodes {
		baseDirs[n.Id] = t.TempDir()
		node := testutils.StartLocalNodeWith(t, baseDirs[n.Id], n.Id, config, trans, nodeConfig, testcore.NopDescriptors())
		nodes[n.Id] = node
		t.Cleanup(node.Stop)
	}
	replica4Store := filepath.Join(baseDirs["node_4"], "raft", "replica_4")
	nodeIds := []string{"node_1", "node_2", "node_3", "node_4"}

	// Wait for a leader, then commit a few entries so catch-up is meaningful.
	testutils.RequireLeader(t, trans, nodeIds, nil)
	client := monstera.NewMonsteraClient(monstera.NewStaticClusterConfigProvider(config), trans, monstera.DefaultClientConfig())
	require.NoError(t, client.Start(context.Background()))
	t.Cleanup(client.Stop)
	for i := 0; i < 10; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = client.UpdateShard(ctx, "Core", shardId, []byte("payload"))
		cancel()
	}

	// --- Add a replica on node_4 (add-only transition) ---
	v2 := proto.Clone(config).(*cluster.Config)
	_, err := v2.AddReplica("Core", shardId, "replica_4", "node_4")
	require.NoError(t, err)
	v2.IncrementVersion()
	for _, id := range nodeIds {
		require.NoError(t, nodes[id].UpdateClusterConfig(context.Background(), v2))
	}

	// node_4 hosts replica_4, the leader now has 3 peers (4 members), and
	// replica_4 catches up to the leader's commit index.
	require.Eventually(t, func() bool {
		states := testutils.AllReplicaStates(trans, nodeIds)
		leader, ok := testutils.FindLeader(states)
		if !ok || leader.Stats.NumPeers != 3 {
			return false
		}
		r4, ok := testutils.FindReplicaState(states, "replica_4")
		return ok && r4.Stats.AppliedIndex >= leader.Stats.CommitIndex && r4.Stats.CommitIndex > 0
	}, 20*time.Second, 200*time.Millisecond, "replica_4 did not join and catch up")
	if perReplicaStores {
		requireDir(t, replica4Store)
	}

	// --- Remove replica_4 (remove-only transition) ---
	v3 := proto.Clone(v2).(*cluster.Config)
	removeReplica(t, v3, shardId, "replica_4")
	v3.IncrementVersion()
	for _, id := range nodeIds {
		require.NoError(t, nodes[id].UpdateClusterConfig(context.Background(), v3))
	}

	// node_4 hosts nothing, and the group is back to 3 members (leader has 2 peers).
	require.Eventually(t, func() bool {
		states := testutils.AllReplicaStates(trans, nodeIds)
		if _, ok := testutils.FindReplicaState(states, "replica_4"); ok {
			return false
		}
		leader, ok := testutils.FindLeader(states)
		return ok && leader.Stats.NumPeers == 2
	}, 20*time.Second, 200*time.Millisecond, "replica_4 was not removed / group did not shrink")
	if perReplicaStores {
		require.NoDirExists(t, replica4Store)
	}
}

func removeReplica(t *testing.T, c *cluster.Config, shardId, replicaId string) {
	t.Helper()
	for _, a := range c.Applications {
		for _, s := range a.Shards {
			if s.Id != shardId {
				continue
			}
			kept := s.Replicas[:0]
			for _, r := range s.Replicas {
				if r.Id != replicaId {
					kept = append(kept, r)
				}
			}
			s.Replicas = kept
			return
		}
	}
	t.Fatalf("shard %s not found", shardId)
}
