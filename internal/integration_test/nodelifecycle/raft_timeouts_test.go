package nodelifecycle

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
	"github.com/evrblk/monstera/internal/integration_test/testutils"
	"github.com/evrblk/monstera/store"
)

// newCounterCluster returns a stopped 3-node cluster of persisted counter cores.
func newCounterCluster(t *testing.T) *restartCluster {
	t.Helper()
	coreDirs := map[string]string{}
	for _, id := range []string{"node_1", "node_2", "node_3"} {
		coreDirs[id] = filepath.Join(t.TempDir(), "cores")
	}
	return newRestartCluster(t, func(nodeId string) (monstera.ApplicationCoreDescriptors, func()) {
		s, err := store.NewBadgerStore(store.DefaultOptions(coreDirs[nodeId]))
		require.NoError(t, err)
		return testcore.CounterDescriptors(s), s.Close
	})
}

// followersCaughtUp reports whether every replica's counter is at want.
func followersCaughtUp(c *restartCluster, want uint64) bool {
	for _, v := range c.counters() {
		if v != want {
			return false
		}
	}
	return true
}

// TestRaftCommitTimeoutBoundsFollowerStaleness checks that NodeConfig's
// RaftCommitTimeout reaches Raft. A leader tells its followers a new commit index
// only with the next AppendEntries, and that is sent when there is something to
// replicate or every RaftCommitTimeout; so after a write, a follower read stays
// stale for about that long. (Heartbeats do not carry the commit index.)
func TestRaftCommitTimeoutBoundsFollowerStaleness(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		c := newCounterCluster(t)
		c.start()

		require.EqualValues(t, 1, c.increment())
		require.Eventually(t, func() bool { return followersCaughtUp(c, 1) },
			time.Second, 20*time.Millisecond, "with the default 250ms commit timeout followers learn of a write within half a second")
	})

	t.Run("long commit timeout", func(t *testing.T) {
		c := newCounterCluster(t)
		c.nodeConfig.RaftCommitTimeout = 4 * time.Second
		c.start()

		start := time.Now()
		require.EqualValues(t, 1, c.increment())

		// The leader has applied it, but the followers have not been told it is
		// committed: a timer that fires between 4s and 8s from now will. (The
		// default would have told them within half a second.)
		require.Never(t, func() bool { return followersCaughtUp(c, 1) },
			time.Second, 50*time.Millisecond, "followers learned of the write long before the commit timeout")

		// And they do learn it, from the timer.
		require.Eventually(t, func() bool { return followersCaughtUp(c, 1) },
			15*time.Second, 100*time.Millisecond, "followers never learned of the write")
		require.Greater(t, time.Since(start), 3*time.Second, "followers must have waited for the commit timer")
	})
}

// TestRaftElectionAndHeartbeatTimeoutBoundFailover checks that NodeConfig's
// RaftElectionTimeout and RaftHeartbeatTimeout reach Raft: a follower that hears
// nothing from a dead leader waits at least HeartbeatTimeout (2s by default,
// randomized up to twice) before campaigning, so with 250ms the survivors elect a
// new leader far sooner than the default could.
func TestRaftElectionAndHeartbeatTimeoutBoundFailover(t *testing.T) {
	c := newCounterCluster(t)
	c.nodeConfig.RaftElectionTimeout = 250 * time.Millisecond
	c.nodeConfig.RaftHeartbeatTimeout = 250 * time.Millisecond
	c.start()
	require.EqualValues(t, 1, c.increment())

	leader, ok := testutils.FindLeader(testutils.AllReplicaStates(c.trans, c.nodeIds))
	require.True(t, ok)
	var leaderNode string
	for _, id := range c.nodeIds {
		if replicaOnNode(t, c.config, id) == leader.ReplicaId {
			leaderNode = id
		}
	}
	require.NotEmpty(t, leaderNode)

	c.nodes[leaderNode].Stop()
	stopped := time.Now()

	var survivors []string
	for _, id := range c.nodeIds {
		if id != leaderNode {
			survivors = append(survivors, id)
		}
	}
	require.Eventually(t, func() bool {
		_, ok := testutils.FindLeader(testutils.AllReplicaStates(c.trans, survivors))
		return ok
	}, 20*time.Second, 25*time.Millisecond, "survivors never elected a leader")

	// With the default 2s timeouts a new leader cannot appear before ~1.6s (the
	// follower's timer started at the last heartbeat, at most 400ms before the
	// kill, and is at least 2s).
	require.Less(t, time.Since(stopped), 1500*time.Millisecond, "failover is as slow as with the default timeouts")
}

// leaderNodeOf returns the id of the node hosting the leader of the cluster's one shard.
func leaderNodeOf(t *testing.T, c *restartCluster) string {
	t.Helper()
	leader, ok := testutils.FindLeader(testutils.AllReplicaStates(c.trans, c.nodeIds))
	require.True(t, ok)
	for _, id := range c.nodeIds {
		if replicaOnNode(t, c.config, id) == leader.ReplicaId {
			return id
		}
	}
	t.Fatalf("no node hosts leader replica %s", leader.ReplicaId)
	return ""
}

// TestRaftLeaderLeaseBoundsLeaderWithoutQuorum checks that NodeConfig's
// RaftLeaderLeaseTimeout reaches Raft. A leader that has lost contact with its
// followers steps down once the lease runs out: with both followers gone, a short
// lease ends the leader's leadership quickly, and a lease as long as the (long)
// heartbeat timeout lets it carry on being leader for seconds.
func TestRaftLeaderLeaseBoundsLeaderWithoutQuorum(t *testing.T) {
	// The follower side is set long, so that nothing but the lease decides.
	setup := func(t *testing.T, lease time.Duration) (c *restartCluster, leaderNode string) {
		c = newCounterCluster(t)
		c.nodeConfig.RaftElectionTimeout = 4 * time.Second
		c.nodeConfig.RaftHeartbeatTimeout = 4 * time.Second
		c.nodeConfig.RaftLeaderLeaseTimeout = lease
		c.start()
		require.EqualValues(t, 1, c.increment())

		leaderNode = leaderNodeOf(t, c)
		for _, id := range c.nodeIds {
			if id != leaderNode {
				c.nodes[id].Stop()
			}
		}
		return c, leaderNode
	}
	t.Run("short lease", func(t *testing.T) {
		c, leaderNode := setup(t, 250*time.Millisecond)
		stopped := time.Now()

		require.Eventually(t, func() bool {
			_, stillLeader := testutils.FindLeader(testutils.AllReplicaStates(c.trans, []string{leaderNode}))
			return !stillLeader
		}, 20*time.Second, 25*time.Millisecond, "the leader never stepped down")

		// With the default lease of 500ms it could not be sooner than ~0.5s after its
		// last contact with a follower, and it is not sooner than the lease here
		// either; what matters is that it is far from the 4s of the heartbeat timeout.
		require.Less(t, time.Since(stopped), 2*time.Second, "the leader held on as if the lease were as long as the heartbeat timeout")
	})

	t.Run("long lease", func(t *testing.T) {
		c, leaderNode := setup(t, 4*time.Second)
		stopped := time.Now()

		// The followers' last contact was at most a heartbeat interval (<= 0.8s) before
		// they stopped, so the lease cannot run out before ~3.2s from now.
		require.Never(t, func() bool {
			_, stillLeader := testutils.FindLeader(testutils.AllReplicaStates(c.trans, []string{leaderNode}))
			return !stillLeader
		}, 2500*time.Millisecond, 50*time.Millisecond, "the leader stepped down within its lease")

		// And it does step down once the lease has run out.
		require.Eventually(t, func() bool {
			_, stillLeader := testutils.FindLeader(testutils.AllReplicaStates(c.trans, []string{leaderNode}))
			return !stillLeader
		}, 20*time.Second, 50*time.Millisecond, "the leader never stepped down")
		require.Greater(t, time.Since(stopped), 3*time.Second)
	})
}
