package nodelifecycle

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
	"github.com/evrblk/monstera/internal/integration_test/testutils"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/transport/local"
)

func replicaOnNode(t *testing.T, config *cluster.Config, nodeId string) string {
	t.Helper()
	for _, a := range config.Applications {
		for _, s := range a.Shards {
			for _, r := range s.Replicas {
				if r.NodeId == nodeId {
					return r.Id
				}
			}
		}
	}
	t.Fatalf("no replica for node %s", nodeId)
	return ""
}

// TestDataDirLayout checks that a node's data dir is organized as raft/,
// snapshots/<replicaId>/, config/ — with no top-level per-replica dir.
func TestDataDirLayout(t *testing.T) {
	config := testutils.SingleShardLocalConfig(t, 3, 3)
	baseDir := t.TempDir()
	trans := local.NewLocalTransport()
	t.Cleanup(func() { _ = trans.Close() })

	// On-disk raft store so the raft/ dir is materialized.
	node := testutils.StartLocalNode(t, baseDir, "node_1", config, trans, false)
	t.Cleanup(node.Stop)

	replicaId := replicaOnNode(t, config, "node_1")

	requireDir(t, filepath.Join(baseDir, "raft"))
	requireDir(t, filepath.Join(baseDir, "snapshots", replicaId))
	requireFile(t, filepath.Join(baseDir, "config", "cluster.json"))

	// The old top-level per-replica dir must no longer exist.
	_, err := os.Stat(filepath.Join(baseDir, replicaId))
	require.True(t, os.IsNotExist(err), "unexpected legacy per-replica dir at <data_dir>/<replicaId>")

	// snapshots/ holds exactly the per-replica dirs.
	entries, err := os.ReadDir(filepath.Join(baseDir, "snapshots"))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, replicaId, entries[0].Name())
}

// TestDataDirLayoutPerReplicaRaftStores checks that with a Raft store per
// replica, raft/ holds one directory named after each replica rather than a
// single shared Badger store: a Badger database (BadgerPerReplica) or a raft-wal
// log (RaftWal).
func TestDataDirLayoutPerReplicaRaftStores(t *testing.T) {
	for kind, marker := range map[monstera.RaftStoreType]string{
		monstera.RaftStoreBadgerPerReplica: "MANIFEST",
		monstera.RaftStoreRaftWal:          "wal-meta.db",
	} {
		t.Run(kind.String(), func(t *testing.T) {
			config := testutils.SingleShardLocalConfig(t, 3, 3)
			baseDir := t.TempDir()
			trans := local.NewLocalTransport()
			t.Cleanup(func() { _ = trans.Close() })

			nodeConfig := monstera.DefaultMonsteraNodeConfig
			nodeConfig.RaftStore = kind
			node := testutils.StartLocalNodeWith(t, baseDir, "node_1", config, trans, nodeConfig, testcore.NopDescriptors())
			t.Cleanup(node.Stop)

			replicaId := replicaOnNode(t, config, "node_1")

			requireDir(t, filepath.Join(baseDir, "raft", replicaId))
			requireFile(t, filepath.Join(baseDir, "raft", replicaId, marker))
			require.NoFileExists(t, filepath.Join(baseDir, "raft", "MANIFEST"))

			entries, err := os.ReadDir(filepath.Join(baseDir, "raft"))
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, replicaId, entries[0].Name())
		})
	}
}

// TestRaftStoreLayoutMismatchRefusesToStart checks that a node does not come up
// over Raft stores laid out the other way: its replicas would start with empty
// logs.
func TestRaftStoreLayoutMismatchRefusesToStart(t *testing.T) {
	config := testutils.SingleShardLocalConfig(t, 3, 3)

	kinds := []monstera.RaftStoreType{monstera.RaftStoreBadgerPerNode, monstera.RaftStoreBadgerPerReplica, monstera.RaftStoreRaftWal}
	for _, first := range kinds {
		for _, second := range kinds {
			if first == second {
				continue
			}
			t.Run(first.String()+" then "+second.String(), func(t *testing.T) {
				baseDir := t.TempDir()
				trans := local.NewLocalTransport()
				t.Cleanup(func() { _ = trans.Close() })

				nodeConfig := monstera.DefaultMonsteraNodeConfig
				nodeConfig.RaftStore = first
				node := testutils.StartLocalNodeWith(t, baseDir, "node_1", config, trans, nodeConfig, testcore.NopDescriptors())
				node.Stop()

				nodeConfig.RaftStore = second
				_, err := monstera.NewNode(baseDir, testcore.NopDescriptors(), nodeConfig, trans)
				require.ErrorContains(t, err, "holds "+first.String())
				require.ErrorContains(t, err, second.String()+" is configured")
			})
		}
	}
}

// TestRaftStoresSurviveRestart checks, for every store type, that every
// replica's Raft log is found again after a restart: a persisted core must not
// see replayed updates twice, and the cluster must keep committing on top of the
// old log.
func TestRaftStoresSurviveRestart(t *testing.T) {
	for _, kind := range []monstera.RaftStoreType{monstera.RaftStoreBadgerPerNode, monstera.RaftStoreBadgerPerReplica, monstera.RaftStoreRaftWal} {
		t.Run(kind.String(), func(t *testing.T) {
			testRaftStoreSurvivesRestart(t, kind)
		})
	}
}

func testRaftStoreSurvivesRestart(t *testing.T, kind monstera.RaftStoreType) {
	const updatesBeforeRestart = 10

	coreDirs := map[string]string{}
	for _, id := range []string{"node_1", "node_2", "node_3"} {
		coreDirs[id] = filepath.Join(t.TempDir(), "cores")
	}
	c := newRestartCluster(t, func(nodeId string) (monstera.ApplicationCoreDescriptors, func()) {
		s, err := store.NewBadgerStore(store.DefaultOptions(coreDirs[nodeId]))
		require.NoError(t, err)
		return testcore.CounterDescriptors(s), s.Close
	})
	c.nodeConfig.RaftStore = kind

	c.start()
	for i := 1; i <= updatesBeforeRestart; i++ {
		require.EqualValues(t, i, c.increment())
	}
	c.requireCounters(updatesBeforeRestart, "replicas did not converge before the restart")
	c.stop()

	if kind != monstera.RaftStoreBadgerPerNode {
		for _, id := range c.nodeIds {
			requireDir(t, filepath.Join(c.baseDirs[id], "raft", replicaOnNode(t, c.config, id)))
		}
	}

	c.start()
	// The counters are persisted too, so the log itself is what shows the stores
	// were found again.
	for _, state := range testutils.AllReplicaStates(c.trans, c.nodeIds) {
		require.GreaterOrEqual(t, state.Stats.LastLogIndex, uint64(updatesBeforeRestart),
			"replica %s lost its Raft log across the restart", state.ReplicaId)
	}
	require.EqualValues(t, updatesBeforeRestart+1, c.increment(),
		"a restarted replica applied its Raft log to its persisted core again")
	c.requireCounters(updatesBeforeRestart+1, "a replica diverged after the restart")
}

// TestConfigPersistsAcrossRestart checks that the applied config is persisted to
// config/cluster.json and resumed from disk on restart (authoritative over any
// config passed at bootstrap time).
func TestConfigPersistsAcrossRestart(t *testing.T) {
	baseDir := t.TempDir()
	seed := testutils.SingleShardLocalConfig(t, 3, 3) // version 1
	configPath := filepath.Join(baseDir, "config", "cluster.json")

	trans1 := local.NewLocalTransport()
	node1 := testutils.StartLocalNode(t, baseDir, "node_1", seed, trans1, true)
	require.EqualValues(t, 1, node1.GetClusterConfig().Version)

	// First boot persists the seed.
	onDisk, err := cluster.LoadConfigFromFile(configPath)
	require.NoError(t, err)
	require.EqualValues(t, 1, onDisk.Version)

	// Apply a newer config version; it must land on disk.
	newCfg := proto.Clone(node1.GetClusterConfig()).(*cluster.Config)
	newCfg.IncrementVersion() // version 2
	require.NoError(t, node1.UpdateClusterConfig(context.Background(), newCfg))

	onDisk, err = cluster.LoadConfigFromFile(configPath)
	require.NoError(t, err)
	require.EqualValues(t, 2, onDisk.Version)

	node1.Stop()
	trans1.Close()

	// Restart with a STALE seed (version 1). The persisted v2 must win.
	trans2 := local.NewLocalTransport()
	t.Cleanup(func() { _ = trans2.Close() })
	node2 := testutils.StartLocalNode(t, baseDir, "node_1", seed, trans2, true)
	t.Cleanup(node2.Stop)
	require.EqualValues(t, 2, node2.GetClusterConfig().Version)
}

func requireDir(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	require.NoError(t, err, "expected directory %s", path)
	require.True(t, info.IsDir(), "%s is not a directory", path)
}

func requireFile(t *testing.T, path string) {
	t.Helper()
	info, err := os.Stat(path)
	require.NoError(t, err, "expected file %s", path)
	require.False(t, info.IsDir(), "%s is a directory, expected file", path)
}
