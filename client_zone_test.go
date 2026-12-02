package monstera

import (
	"bytes"
	"context"
	"log"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/evrblk/monstera/transport"
)

const zoneTestReads = 200

// zoneTestClient builds a Client over a recording transport and the standard
// 3-node, single-shard test config (replicas on node_1, node_2, node_3), with
// the given zone labels applied to the nodes and the given client zone.
func zoneTestClient(t *testing.T, nodeZones map[string]string, clientZone string) (*Client, *recordingDataPlane) {
	t.Helper()

	cfg := CreateEmptyClientTestConfig(t)
	for nodeId, zone := range nodeZones {
		require.NoError(t, cfg.SetNodeZone(nodeId, zone))
	}
	require.NoError(t, cfg.Validate())

	fake := &recordingDataPlane{readErrs: make(map[string]error)}
	c := &Client{
		config:        ClientConfig{Zone: clientZone, MaxRetriesOnSingleReplica: 1}.withDefaults(),
		trans:         fake,
		replicaStates: make(map[string]*transport.ReplicaState),
	}
	c.onConfig(cfg)
	return c, fake
}

// firstNodes performs n follower-allowed reads and returns how many times each
// node was the first one tried.
func firstNodes(t *testing.T, c *Client, fake *recordingDataPlane, n int) map[string]int {
	t.Helper()

	fake.readNodes = nil
	for range n {
		_, err := c.Read(context.Background(), "app", 0, true, []byte("x"))
		require.NoError(t, err)
	}
	require.Len(t, fake.readNodes, n, "every read succeeds on its first node")

	counts := make(map[string]int)
	for _, nodeId := range fake.readNodes {
		counts[nodeId]++
	}
	return counts
}

func TestClientZone_FollowerReadsPreferSameZone(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-b")

	require.Equal(t, map[string]int{"node_2": zoneTestReads}, firstNodes(t, c, fake, zoneTestReads))
}

func TestClientZone_ReadShardPrefersSameZone(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-c")
	shard, err := c.currentRouter().FindShardByShardKey("app", 0)
	require.NoError(t, err)

	for range zoneTestReads {
		_, err := c.ReadShard(context.Background(), "app", shard.Id, true, []byte("x"))
		require.NoError(t, err)
	}
	for _, nodeId := range fake.readNodes {
		require.Equal(t, "node_3", nodeId)
	}
}

func TestClientZone_NoClientZoneIsUniform(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "")

	counts := firstNodes(t, c, fake, zoneTestReads)
	require.Len(t, counts, 3, "without a client zone every replica is tried first sometimes: %v", counts)
}

func TestClientZone_ClientZoneWithoutMatchingNodesIsUniform(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-typo")

	counts := firstNodes(t, c, fake, zoneTestReads)
	require.Len(t, counts, 3, "a zone no node has must not skew routing: %v", counts)
}

func TestClientZone_UnlabeledNodesAreNotPreferred(t *testing.T) {
	// Only node_1 is labeled; node_2 and node_3 count as "other" for zone-a.
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a"}, "zone-a")
	require.Equal(t, map[string]int{"node_1": zoneTestReads}, firstNodes(t, c, fake, zoneTestReads))

	// A client in a zone that only unlabeled nodes could serve has no preference.
	c, fake = zoneTestClient(t, map[string]string{"node_1": "zone-a"}, "zone-b")
	require.Len(t, firstNodes(t, c, fake, zoneTestReads), 3)
}

func TestClientZone_SeveralReplicasInClientZone(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-a", "node_3": "zone-b"}, "zone-a")

	counts := firstNodes(t, c, fake, zoneTestReads)
	require.NotContains(t, counts, "node_3", "the remote replica must never be tried while a local one exists")
	require.Contains(t, counts, "node_1")
	require.Contains(t, counts, "node_2")
}

func TestClientZone_FallsBackWhenLocalReplicaIsDown(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-b")
	fake.readErrs["node_2"] = status.Error(codes.Unavailable, "node is down")

	for range zoneTestReads {
		fake.readNodes = nil
		resp, err := c.Read(context.Background(), "app", 0, true, []byte("x"))
		require.NoError(t, err, "a down local replica must not fail the read")
		require.Equal(t, []byte("ok"), resp.Data)

		// The local replica is tried first, then exactly one remote replica serves it.
		require.Len(t, fake.readNodes, 2)
		require.Equal(t, "node_2", fake.readNodes[0])
		require.Contains(t, []string{"node_1", "node_3"}, fake.readNodes[1])
	}
}

// A replica that is up but fails with something other than an "unavailable"
// code (a node that is not READY yet, or a config version behind, answers
// Unknown) must not fail follower reads: with the zone preference it is always
// the first choice for its zone, so every read of that zone would hit it.
func TestClientZone_FallsBackWhenLocalReplicaErrors(t *testing.T) {
	notReady := status.Error(codes.Unknown, "node is not ready")

	for _, tc := range []struct {
		name       string
		clientZone string
	}{
		{"client in the zone of the failing node", "zone-b"},
		{"client without a zone", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, tc.clientZone)
			fake.readErrs["node_2"] = notReady

			for range zoneTestReads {
				fake.readNodes = nil
				resp, err := c.Read(context.Background(), "app", 0, true, []byte("x"))
				require.NoError(t, err, "one failing replica must not fail the read")
				require.Equal(t, []byte("ok"), resp.Data)

				// The failing node is never the one that served it.
				require.NotEmpty(t, fake.readNodes)
				require.NotEqual(t, "node_2", fake.readNodes[len(fake.readNodes)-1])
				if tc.clientZone == "zone-b" {
					require.Equal(t, "node_2", fake.readNodes[0])
					require.Len(t, fake.readNodes, 2)
				}
			}
		})
	}
}

// A node that accepts the request and never answers must not use up the whole
// deadline of a follower read: each attempt gets its share, so the replicas
// behind it still get to answer.
func TestClientZone_FallsBackWhenLocalReplicaIsBlackholed(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-b")
	fake.blockedNodes = map[string]bool{"node_2": true}

	for range 3 {
		fake.readNodes = nil
		ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
		resp, err := c.Read(ctx, "app", 0, true, []byte("x"))
		cancel()

		require.NoError(t, err, "the replicas behind a blackholed one must still be tried")
		require.Equal(t, []byte("ok"), resp.Data)
		require.Len(t, fake.readNodes, 2)
		require.Equal(t, "node_2", fake.readNodes[0])
		require.Contains(t, []string{"node_1", "node_3"}, fake.readNodes[1])
	}
}

func TestClientZone_AllReplicasFailing(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-b")
	for _, nodeId := range []string{"node_1", "node_2", "node_3"} {
		fake.readErrs[nodeId] = status.Error(codes.Unknown, "node is not ready")
	}

	_, err := c.Read(context.Background(), "app", 0, true, []byte("x"))
	require.ErrorIs(t, err, ErrAllReplicasFailed)
	require.ErrorContains(t, err, "node is not ready", "the last replica's error must not be lost")
	require.ElementsMatch(t, []string{"node_1", "node_2", "node_3"}, fake.readNodes, "every replica is tried once")
}

func TestClientZone_FollowerReadStopsWhenCallerContextIsDone(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-b")
	fake.blockedNodes = map[string]bool{"node_1": true, "node_2": true, "node_3": true}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.Read(ctx, "app", 0, true, []byte("x"))
	require.ErrorIs(t, err, ErrAllReplicasFailed)
	require.ErrorIs(t, err, context.Canceled)
	require.Len(t, fake.readNodes, 1, "the other replicas cannot do better with a done context")
}

// Reads that must go to the leader keep failing fast on an error that is not
// about the node being down: it is the leader's answer, not a reason to ask
// replicas that cannot serve the read.
func TestClientZone_LeaderOnlyReadDoesNotFailOverOnOtherErrors(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-b")
	c.replicaStates["rpl_live_1"] = &transport.ReplicaState{ReplicaId: "rpl_live_1", RaftState: transport.RaftStateLeader}
	fake.readErrs["node_1"] = status.Error(codes.Unknown, "boom")

	_, err := c.Read(context.Background(), "app", 0, false, []byte("x"))
	require.ErrorContains(t, err, "monsteraClient.Read")
	require.ErrorContains(t, err, "boom")
	require.Equal(t, []string{"node_1"}, fake.readNodes)
}

func TestClientZone_ReadsWithoutFollowersStayLeaderFirst(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-b")
	c.replicaStates["rpl_live_1"] = &transport.ReplicaState{ReplicaId: "rpl_live_1", RaftState: transport.RaftStateLeader}

	for range zoneTestReads {
		_, err := c.Read(context.Background(), "app", 0, false, []byte("x"))
		require.NoError(t, err)
	}
	for _, nodeId := range fake.readNodes {
		require.Equal(t, "node_1", nodeId, "a leader-only read must go to the leader regardless of zone")
	}
}

func TestClientZone_FollowsConfigChanges(t *testing.T) {
	c, fake := zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-b")
	require.Equal(t, map[string]int{"node_2": zoneTestReads}, firstNodes(t, c, fake, zoneTestReads))

	// A newer config relabels the nodes; the client's zone now matches node_3.
	next := CreateEmptyClientTestConfig(t)
	next.Version = c.currentConfig().Version + 1
	require.NoError(t, next.SetNodeZone("node_1", "zone-a"))
	require.NoError(t, next.SetNodeZone("node_2", "zone-c"))
	require.NoError(t, next.SetNodeZone("node_3", "zone-b"))
	c.onConfig(next)

	require.Equal(t, map[string]int{"node_3": zoneTestReads}, firstNodes(t, c, fake, zoneTestReads))
}

func TestClientZone_WarnsWhenNoNodeHasTheZone(t *testing.T) {
	var buf bytes.Buffer
	original := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(original) })

	zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-b")
	require.NotContains(t, buf.String(), "will not prefer a zone", "a known zone must not warn")

	zoneTestClient(t, map[string]string{"node_1": "zone-a", "node_2": "zone-b", "node_3": "zone-c"}, "zone-typo")
	require.Contains(t, buf.String(), `no node in cluster config version`)
	require.Contains(t, buf.String(), `"zone-typo"`)

	buf.Reset()
	zoneTestClient(t, nil, "")
	require.Empty(t, buf.String(), "a client without a zone never warns")
}
