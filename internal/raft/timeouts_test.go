package raft

import (
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func TestTimeoutsZeroValueMeansDefaults(t *testing.T) {
	require.Equal(t, DefaultTimeouts(), Timeouts{}.WithDefaults())
	require.Equal(t,
		Timeouts{Election: 5 * time.Second, Heartbeat: DefaultHeartbeatTimeout, Commit: DefaultCommitTimeout, LeaderLease: DefaultLeaderLeaseTimeout},
		Timeouts{Election: 5 * time.Second}.WithDefaults())
	require.Equal(t,
		DefaultTimeouts(),
		Timeouts{Election: -1, Heartbeat: -time.Second, Commit: -1, LeaderLease: -1}.WithDefaults(), "non-positive means default")
}

// The default leader lease depends on the heartbeat timeout, which it may not
// exceed: 500ms, or the heartbeat timeout if that is shorter.
func TestLeaderLeaseDefaultFollowsHeartbeat(t *testing.T) {
	require.Equal(t, 500*time.Millisecond, Timeouts{}.WithDefaults().LeaderLease)
	require.Equal(t, 500*time.Millisecond, Timeouts{Heartbeat: time.Second}.WithDefaults().LeaderLease)
	require.Equal(t, 200*time.Millisecond, Timeouts{Election: 300 * time.Millisecond, Heartbeat: 200 * time.Millisecond}.WithDefaults().LeaderLease)

	// An explicit lease is kept.
	require.Equal(t, 100*time.Millisecond, Timeouts{Heartbeat: time.Second, LeaderLease: 100 * time.Millisecond}.WithDefaults().LeaderLease)
	require.Equal(t, 1500*time.Millisecond, Timeouts{LeaderLease: 1500 * time.Millisecond}.WithDefaults().LeaderLease)
}

// The defaults are pinned: the election and heartbeat timeouts Monstera has
// always used, and a commit timeout of five times hashicorp/raft's own 50ms.
func TestDefaultTimeouts(t *testing.T) {
	require.Equal(t, 2*time.Second, DefaultElectionTimeout)
	require.Equal(t, 2*time.Second, DefaultHeartbeatTimeout)
	require.Equal(t, 250*time.Millisecond, DefaultCommitTimeout)
	require.Equal(t, 5*hraft.DefaultConfig().CommitTimeout, DefaultCommitTimeout)
	// The lease is hashicorp/raft's own.
	require.Equal(t, 500*time.Millisecond, DefaultLeaderLeaseTimeout)
	require.Equal(t, hraft.DefaultConfig().LeaderLeaseTimeout, DefaultLeaderLeaseTimeout)
}

func TestTimeoutsAreAppliedToRaftConfig(t *testing.T) {
	cfg := hraft.DefaultConfig()
	Timeouts{Election: 7 * time.Second, Heartbeat: 3 * time.Second, Commit: 400 * time.Millisecond, LeaderLease: 1200 * time.Millisecond}.WithDefaults().apply(cfg)

	require.Equal(t, 7*time.Second, cfg.ElectionTimeout)
	require.Equal(t, 3*time.Second, cfg.HeartbeatTimeout)
	require.Equal(t, 400*time.Millisecond, cfg.CommitTimeout)
	require.Equal(t, 1200*time.Millisecond, cfg.LeaderLeaseTimeout)

	// Left unset, the lease is hashicorp/raft's own.
	cfg = hraft.DefaultConfig()
	Timeouts{Election: 7 * time.Second, Heartbeat: 3 * time.Second}.WithDefaults().apply(cfg)
	require.Equal(t, 500*time.Millisecond, cfg.LeaderLeaseTimeout)
}

// hashicorp/raft refuses a leader lease longer than the heartbeat timeout. A short
// heartbeat timeout alone must therefore not fail: the default lease follows it.
func TestShortHeartbeatShortensDefaultLeaderLease(t *testing.T) {
	cfg := hraft.DefaultConfig()
	Timeouts{Election: 300 * time.Millisecond, Heartbeat: 200 * time.Millisecond}.WithDefaults().apply(cfg)

	require.Equal(t, 200*time.Millisecond, cfg.LeaderLeaseTimeout)
	cfg.LocalID = "r"
	require.NoError(t, hraft.ValidateConfig(cfg))
}

func TestTimeoutsValidate(t *testing.T) {
	for name, tc := range map[string]struct {
		in      Timeouts
		wantErr string
	}{
		"defaults":                  {Timeouts{}, ""},
		"all set":                   {Timeouts{Election: 3 * time.Second, Heartbeat: time.Second, Commit: time.Second}, ""},
		"election equals heartbeat": {Timeouts{Election: time.Second, Heartbeat: time.Second}, ""},
		"fast failover":             {Timeouts{Election: 300 * time.Millisecond, Heartbeat: 100 * time.Millisecond}, ""},
		"election below heartbeat":  {Timeouts{Election: time.Second, Heartbeat: 3 * time.Second}, "ElectionTimeout"},
		"election below default hb": {Timeouts{Election: time.Second}, "ElectionTimeout"},
		"heartbeat too low":         {Timeouts{Election: time.Second, Heartbeat: time.Millisecond}, "HeartbeatTimeout is too low"},
		"commit below 1ms":          {Timeouts{Commit: time.Microsecond}, "CommitTimeout is too low"},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.in.Validate()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
