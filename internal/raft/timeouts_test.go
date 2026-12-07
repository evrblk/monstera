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
		Timeouts{Election: 5 * time.Second, Heartbeat: DefaultHeartbeatTimeout, Commit: DefaultCommitTimeout},
		Timeouts{Election: 5 * time.Second}.WithDefaults())
	require.Equal(t,
		DefaultTimeouts(),
		Timeouts{Election: -1, Heartbeat: -time.Second, Commit: -1}.WithDefaults(), "non-positive means default")
}

// The defaults are pinned: the election and heartbeat timeouts Monstera has
// always used, and a commit timeout of five times hashicorp/raft's own 50ms.
func TestDefaultTimeouts(t *testing.T) {
	require.Equal(t, 2*time.Second, DefaultElectionTimeout)
	require.Equal(t, 2*time.Second, DefaultHeartbeatTimeout)
	require.Equal(t, 250*time.Millisecond, DefaultCommitTimeout)
	require.Equal(t, 5*hraft.DefaultConfig().CommitTimeout, DefaultCommitTimeout)
}

func TestTimeoutsAreAppliedToRaftConfig(t *testing.T) {
	cfg := hraft.DefaultConfig()
	Timeouts{Election: 7 * time.Second, Heartbeat: 3 * time.Second, Commit: 400 * time.Millisecond}.apply(cfg)

	require.Equal(t, 7*time.Second, cfg.ElectionTimeout)
	require.Equal(t, 3*time.Second, cfg.HeartbeatTimeout)
	require.Equal(t, 400*time.Millisecond, cfg.CommitTimeout)
	require.Equal(t, 500*time.Millisecond, cfg.LeaderLeaseTimeout, "default lease is kept while it fits")
}

// hashicorp/raft refuses a leader lease longer than the heartbeat timeout, so a
// short heartbeat timeout must shorten the lease instead of failing.
func TestShortHeartbeatShortensLeaderLease(t *testing.T) {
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
