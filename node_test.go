package monstera

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
)

// TestNodeGetClusterConfigReturnsClone verifies GetClusterConfig hands back an
// independent deep copy, so a caller cannot mutate the node's live config
// through the returned pointer (and nil stays nil when unprovisioned).
func TestNodeGetClusterConfigReturnsClone(t *testing.T) {
	cfg := &cluster.Config{
		Version: 1,
		Nodes:   []*cluster.Node{{Id: "n", GrpcAddress: "addr"}},
	}
	n := &Node{clusterConfig: cfg}

	got := n.GetClusterConfig()
	require.NotSame(t, cfg, got, "must not return the live config pointer")
	require.EqualValues(t, 1, got.Version)

	got.Version = 99
	require.EqualValues(t, 1, n.clusterConfig.Version, "mutation of the returned config must not reach the node")

	require.Nil(t, (&Node{}).GetClusterConfig(), "unprovisioned node returns nil")
}

// TestNewNodeDefaultsNonPositiveConfig checks that a hand-built NodeConfig is
// usable without filling in every knob. Left at zero, MembershipReconcileInterval
// panics time.NewTicker in the reconcile goroutine, MaxHops rejects every request
// on its first hop, and the timeouts produce already-expired contexts.
func TestNewNodeDefaultsNonPositiveConfig(t *testing.T) {
	node, err := NewNode(t.TempDir(), ApplicationCoreDescriptors{}, NodeConfig{RaftStore: RaftStoreInMemory}, nil)
	require.NoError(t, err)
	defer node.raftStores.Close()

	// DefaultMonsteraNodeConfig leaves RaftLeaderLeaseTimeout unset, since its default
	// follows the heartbeat timeout; defaulting fills it in.
	expected := DefaultMonsteraNodeConfig.withDefaults()
	expected.RaftStore = RaftStoreInMemory
	require.Equal(t, 500*time.Millisecond, expected.RaftLeaderLeaseTimeout)
	require.Equal(t, expected, node.nodeConfig)
}

// TestNodeConfigWithDefaultsKeepsExplicitValues makes sure defaulting only fills
// gaps and never overrides what the caller asked for. RaftStore has no default
// to fill: its zero value is a real choice (RaftStoreBadgerPerNode), not an unset
// field.
func TestNodeConfigWithDefaultsKeepsExplicitValues(t *testing.T) {
	cfg := NodeConfig{
		MaxHops:                     1,
		MaxReadTimeout:              2,
		MaxUpdateTimeout:            3,
		RaftStore:                   RaftStoreRaftWal,
		RaftElectionTimeout:         16,
		RaftHeartbeatTimeout:        17,
		RaftCommitTimeout:           18,
		RaftLeaderLeaseTimeout:      19,
		MembershipReconcileInterval: 4,
		MetricsSampleInterval:       5,
		SnapshotSessionTimeout:      6,
		CoreLogPolicy:               CoreLogPolicy{MinLevel: slog.LevelWarn, LeaderOnly: true, IncludeReplay: true},
		WorkerPollInterval:          7,
		WorkerStopTimeout:           8,
		WorkerStallTimeout:          9,
		WorkerBarrierTimeout:        10,
		WorkerEnqueueTimeout:        11,
		WorkerMaxInflightProposals:  12,
		MaxLeakedWorkers:            13,
		WorkerRestartBackoffMin:     14,
		WorkerRestartBackoffMax:     15,
		DisabledShardWorkers:        []string{"Core/gc"},
	}
	require.Equal(t, cfg, cfg.withDefaults())

	require.Equal(t, RaftStoreBadgerPerNode, NodeConfig{}.withDefaults().RaftStore)
}

// TestNodeConfigRaftTimeoutDefaults pins the defaults of the Raft timers: the 2s
// election and heartbeat timeouts Monstera has always used, and a 250ms commit
// timeout (five times hashicorp/raft's own 50ms).
func TestNodeConfigRaftTimeoutDefaults(t *testing.T) {
	cfg := NodeConfig{}.withDefaults()
	require.Equal(t, 2*time.Second, cfg.RaftElectionTimeout)
	require.Equal(t, 2*time.Second, cfg.RaftHeartbeatTimeout)
	require.Equal(t, 250*time.Millisecond, cfg.RaftCommitTimeout)
	require.Equal(t, raft.DefaultTimeouts(), cfg.raftTimeouts())
	require.Equal(t, DefaultMonsteraNodeConfig.RaftElectionTimeout, cfg.RaftElectionTimeout)
	require.Equal(t, DefaultMonsteraNodeConfig.RaftHeartbeatTimeout, cfg.RaftHeartbeatTimeout)
	require.Equal(t, DefaultMonsteraNodeConfig.RaftCommitTimeout, cfg.RaftCommitTimeout)

	// A non-positive value means the default, like every other duration knob.
	cfg = NodeConfig{RaftCommitTimeout: -time.Second}.withDefaults()
	require.Equal(t, 250*time.Millisecond, cfg.RaftCommitTimeout)

	// hashicorp/raft's own 50ms is a legitimate setting.
	cfg = NodeConfig{RaftCommitTimeout: 50 * time.Millisecond}.withDefaults()
	require.Equal(t, 50*time.Millisecond, cfg.RaftCommitTimeout)

	// Explicit values reach the Raft layer unchanged.
	cfg = NodeConfig{RaftElectionTimeout: 6 * time.Second, RaftHeartbeatTimeout: 3 * time.Second, RaftCommitTimeout: 500 * time.Millisecond, RaftLeaderLeaseTimeout: time.Second}.withDefaults()
	require.Equal(t, raft.Timeouts{Election: 6 * time.Second, Heartbeat: 3 * time.Second, Commit: 500 * time.Millisecond, LeaderLease: time.Second}, cfg.raftTimeouts())
}

// The leader lease defaults to 500ms, or to the heartbeat timeout when that is
// shorter, since it may not exceed it. So a config that only shortens the heartbeat
// timeout, typically a copy of DefaultMonsteraNodeConfig, stays valid.
func TestNodeConfigLeaderLeaseDefault(t *testing.T) {
	require.Equal(t, 500*time.Millisecond, NodeConfig{}.withDefaults().RaftLeaderLeaseTimeout)

	cfg := DefaultMonsteraNodeConfig
	require.Zero(t, cfg.RaftLeaderLeaseTimeout)
	cfg.RaftElectionTimeout = 300 * time.Millisecond
	cfg.RaftHeartbeatTimeout = 200 * time.Millisecond
	cfg = cfg.withDefaults()
	require.Equal(t, 200*time.Millisecond, cfg.RaftLeaderLeaseTimeout)
	require.NoError(t, cfg.validate())

	// Explicit stays.
	cfg = NodeConfig{RaftLeaderLeaseTimeout: 100 * time.Millisecond}.withDefaults()
	require.Equal(t, 100*time.Millisecond, cfg.RaftLeaderLeaseTimeout)
}

func TestNodeConfigValidate(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg     NodeConfig
		wantErr string
	}{
		"zero value":               {NodeConfig{}, ""},
		"defaults":                 {DefaultMonsteraNodeConfig, ""},
		"each store type: node":    {NodeConfig{RaftStore: RaftStoreBadgerPerNode}, ""},
		"each store type: replica": {NodeConfig{RaftStore: RaftStoreBadgerPerReplica}, ""},
		"each store type: wal":     {NodeConfig{RaftStore: RaftStoreRaftWal}, ""},
		"in-memory":                {NodeConfig{RaftStore: RaftStoreInMemory}, ""},
		"unknown store type":       {NodeConfig{RaftStore: RaftStoreType(42)}, "RaftStore"},
		"slow commit":              {NodeConfig{RaftCommitTimeout: 5 * time.Second}, ""},
		"election below heartbeat": {NodeConfig{RaftElectionTimeout: time.Second, RaftHeartbeatTimeout: 3 * time.Second}, "ElectionTimeout"},
		"election below default":   {NodeConfig{RaftElectionTimeout: time.Second}, "ElectionTimeout"},
		"heartbeat too low":        {NodeConfig{RaftElectionTimeout: time.Second, RaftHeartbeatTimeout: time.Millisecond}, "HeartbeatTimeout"},
		"commit too low":           {NodeConfig{RaftCommitTimeout: time.Microsecond}, "CommitTimeout"},
		"explicit lease":           {NodeConfig{RaftLeaderLeaseTimeout: 100 * time.Millisecond}, ""},
		"lease above heartbeat":    {NodeConfig{RaftLeaderLeaseTimeout: 3 * time.Second}, "LeaderLeaseTimeout"},
		"lease below 5ms":          {NodeConfig{RaftLeaderLeaseTimeout: time.Millisecond}, "LeaderLeaseTimeout"},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.cfg.withDefaults().validate()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// A config that cannot run is refused when the node is created, not when its
// first replica panics.
func TestNewNodeRejectsInvalidConfig(t *testing.T) {
	for name, cfg := range map[string]NodeConfig{
		"election below heartbeat": {RaftStore: RaftStoreInMemory, RaftElectionTimeout: time.Second, RaftHeartbeatTimeout: 3 * time.Second},
		"unknown store type":       {RaftStore: RaftStoreType(42)},
		"lease above heartbeat":    {RaftStore: RaftStoreInMemory, RaftLeaderLeaseTimeout: 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			node, err := NewNode(t.TempDir(), ApplicationCoreDescriptors{}, cfg, nil)
			require.ErrorContains(t, err, "invalid node config")
			require.Nil(t, node)
		})
	}
}

// Every store type can be brought up by a node, and a node refuses a dir that
// holds another type's state.
func TestNewNodeRaftStoreTypes(t *testing.T) {
	for _, kind := range []RaftStoreType{RaftStoreBadgerPerNode, RaftStoreBadgerPerReplica, RaftStoreRaftWal, RaftStoreInMemory} {
		t.Run(kind.String(), func(t *testing.T) {
			dir := t.TempDir()
			node, err := NewNode(dir, ApplicationCoreDescriptors{}, NodeConfig{RaftStore: kind}, nil)
			require.NoError(t, err)
			rs, err := node.raftStores.ForReplica("r1")
			require.NoError(t, err)
			require.NotNil(t, rs.Log)
			node.raftStores.Close()

			if kind == RaftStoreInMemory {
				// Nothing on disk to conflict with.
				return
			}
			other := RaftStoreRaftWal
			if kind == RaftStoreRaftWal {
				other = RaftStoreBadgerPerNode
			}
			_, err = NewNode(dir, ApplicationCoreDescriptors{}, NodeConfig{RaftStore: other}, nil)
			require.ErrorContains(t, err, "not interchangeable")
		})
	}
}

// TestNodeConfigWorkerStallTimeout pins the one worker knob whose zero and
// negative values mean different things: zero is "use the default", negative
// is "stall detection off".
func TestNodeConfigWorkerStallTimeout(t *testing.T) {
	require.EqualValues(t, defaultWorkerStallTimeout, NodeConfig{}.withDefaults().WorkerStallTimeout)
	require.Negative(t, NodeConfig{WorkerStallTimeout: -1}.withDefaults().WorkerStallTimeout)
}
