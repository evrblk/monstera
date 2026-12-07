package nodelifecycle

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
	"github.com/evrblk/monstera/internal/integration_test/testutils"
	"github.com/evrblk/monstera/transport"
	"github.com/evrblk/monstera/transport/local"
)

// restartCluster is a 3-node, 3-replica cluster of persisted counter cores whose
// Raft stores and core storage outlive the nodes, as on real machines: stop
// followed by start brings up fresh processes over the same disks.
type restartCluster struct {
	t       *testing.T
	config  *cluster.Config
	shardId string
	nodeIds []string

	baseDirs map[string]string
	// nodeConfig configures every node, at every start.
	nodeConfig monstera.NodeConfig
	// open builds the application cores of a node, at every start. The function
	// it returns releases what open acquired, after the node has stopped.
	open func(nodeId string) (monstera.ApplicationCoreDescriptors, func())

	nodes    map[string]*monstera.Node
	trans    *local.LocalTransport
	releases []func()
}

func newRestartCluster(t *testing.T, open func(nodeId string) (monstera.ApplicationCoreDescriptors, func())) *restartCluster {
	t.Helper()
	config := testutils.SingleShardLocalConfig(t, 3, 3)
	c := &restartCluster{
		t:          t,
		config:     config,
		shardId:    config.Applications[0].Shards[0].Id,
		nodeIds:    []string{"node_1", "node_2", "node_3"},
		baseDirs:   map[string]string{},
		nodeConfig: monstera.DefaultMonsteraNodeConfig,
		open:       open,
	}
	for _, id := range c.nodeIds {
		c.baseDirs[id] = t.TempDir()
	}
	t.Cleanup(c.stop)
	return c
}

// start brings every node up over its data dir, with on-disk Raft stores, and
// waits for a leader.
func (c *restartCluster) start() {
	c.t.Helper()
	c.nodes = map[string]*monstera.Node{}
	c.trans = local.NewLocalTransport()
	for _, id := range c.nodeIds {
		descriptors, release := c.open(id)
		c.releases = append(c.releases, release)
		c.nodes[id] = testutils.StartLocalNodeWith(c.t, c.baseDirs[id], id, c.config, c.trans, c.nodeConfig, descriptors)
	}
	testutils.RequireLeader(c.t, c.trans, c.nodeIds, nil)
}

// stop stops every node and releases what the cores held. Idempotent.
func (c *restartCluster) stop() {
	for _, n := range c.nodes {
		n.Stop()
	}
	c.nodes = nil
	if c.trans != nil {
		_ = c.trans.Close()
		c.trans = nil
	}
	for _, release := range c.releases {
		release()
	}
	c.releases = nil
}

// increment adds one through node_1, which forwards to the leader, and returns
// the counter value the leader's core reports.
func (c *restartCluster) increment() uint64 {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := c.nodes["node_1"].Update(ctx, &transport.UpdateRequest{ApplicationName: "Core", ShardId: c.shardId})
	require.NoError(c.t, err)
	return testcore.DecodeCounter(resp.Payload)
}

// counters reads the counter of every replica from its own node.
func (c *restartCluster) counters() map[string]uint64 {
	c.t.Helper()
	out := map[string]uint64{}
	for _, id := range c.nodeIds {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := c.nodes[id].Read(ctx, &transport.ReadRequest{ApplicationName: "Core", ShardId: c.shardId, AllowReadFromFollowers: true})
		cancel()
		require.NoError(c.t, err)
		out[id] = testcore.DecodeCounter(resp.Payload)
	}
	return out
}

// requireCounters waits until every replica holds want.
func (c *restartCluster) requireCounters(want uint64, msg string) {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		got := c.counters()
		converged := true
		for _, v := range got {
			if v != want {
				converged = false
			}
		}
		if converged {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("%s: want every replica at %d, got %v", msg, want, got)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// snapshotAll makes every replica take a Raft snapshot and waits until each has.
func (c *restartCluster) snapshotAll() {
	c.t.Helper()
	for _, id := range c.nodeIds {
		require.NoError(c.t, c.trans.TriggerSnapshot(context.Background(), id, replicaOnNode(c.t, c.config, id)))
	}
	require.Eventually(c.t, func() bool {
		states := testutils.AllReplicaStates(c.trans, c.nodeIds)
		if len(states) != len(c.nodeIds) {
			return false
		}
		for _, s := range states {
			if s.Stats.LastSnapshotIndex == 0 {
				return false
			}
		}
		return true
	}, 20*time.Second, 50*time.Millisecond, "not every replica took a snapshot")
}
