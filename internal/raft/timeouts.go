package raft

import (
	"fmt"
	"time"

	hraft "github.com/hashicorp/raft"
)

const (
	// DefaultElectionTimeout is how long a follower waits without hearing from a
	// leader before it starts an election (randomized up to 2x by hashicorp/raft).
	DefaultElectionTimeout = 2 * time.Second

	// DefaultHeartbeatTimeout is how long a follower waits without contact from the
	// leader before it considers it lost. The leader sends a heartbeat to each
	// follower every HeartbeatTimeout/10 (randomized up to 2x).
	DefaultHeartbeatTimeout = 2 * time.Second

	// DefaultCommitTimeout is the interval of the empty AppendEntries a leader
	// sends to each follower when there is nothing to replicate, so that followers
	// learn the leader's commit index (randomized up to 2x). hashicorp/raft's own
	// default is 50ms; five times that halves the message rate, and with it the CPU,
	// of an idle cluster, while a follower read stays stale for at most half a second
	// after writes stop.
	DefaultCommitTimeout = 250 * time.Millisecond

	// DefaultLeaderLeaseTimeout is how long a leader may go without contact from a
	// quorum of its group before it steps down (hashicorp/raft's own default). It is
	// the default only while it fits: hashicorp/raft rejects a lease longer than the
	// heartbeat timeout, so with a heartbeat timeout below it the default is the
	// heartbeat timeout.
	DefaultLeaderLeaseTimeout = 500 * time.Millisecond
)

// Timeouts are the timers of one Raft replica. A zero field means its default.
// See hashicorp/raft's Config for the full semantics of each.
type Timeouts struct {
	// Election is the follower's no-leader-contact time before it campaigns. It
	// must not be smaller than Heartbeat.
	Election time.Duration

	// Heartbeat is the follower's no-leader-contact time before it considers the
	// leader lost, and ten times the leader's heartbeat interval. Together with
	// Election it bounds how long a failover takes. It also bounds the leader
	// lease: a leader that cannot reach a quorum for min(Heartbeat, 500ms) steps
	// down.
	Heartbeat time.Duration

	// Commit is how often a leader with nothing to replicate still sends each
	// follower an AppendEntries, only so that followers learn the commit index.
	// Every shard's leader does this for every follower, so it dominates the
	// message rate of an idle cluster, and the CPU that goes with it. A larger
	// value cuts that traffic proportionally, at the cost of followers learning of
	// the last writes up to 2x Commit late, which is how stale a follower read can
	// be right after writes stop. Replication of new writes is not delayed: it is
	// triggered immediately, not by this timer.
	Commit time.Duration

	// LeaderLease is how long a leader may go without contact from a quorum of its
	// group before it steps down. A leader checks about once per lease. Until it
	// steps down, a leader cut off from its quorum goes on serving reads as leader
	// and accepting updates that cannot commit, so a shorter lease bounds that
	// sooner; a longer one makes a leader less likely to step down over a pause (a
	// long GC, a stalled disk) that does not cost it its quorum. It must not exceed
	// Heartbeat, so that the leader gives up before its followers elect another.
	// Zero means DefaultLeaderLeaseTimeout, or Heartbeat if that is shorter.
	LeaderLease time.Duration
}

// DefaultTimeouts returns the default timers.
func DefaultTimeouts() Timeouts {
	return Timeouts{
		Election:  DefaultElectionTimeout,
		Heartbeat: DefaultHeartbeatTimeout,
		Commit:    DefaultCommitTimeout,

		LeaderLease: DefaultLeaderLeaseTimeout,
	}
}

// WithDefaults returns t with every non-positive field replaced by its default.
func (t Timeouts) WithDefaults() Timeouts {
	if t.Election <= 0 {
		t.Election = DefaultElectionTimeout
	}
	if t.Heartbeat <= 0 {
		t.Heartbeat = DefaultHeartbeatTimeout
	}
	if t.Commit <= 0 {
		t.Commit = DefaultCommitTimeout
	}
	if t.LeaderLease <= 0 {
		t.LeaderLease = min(DefaultLeaderLeaseTimeout, t.Heartbeat)
	}
	return t
}

// Validate reports whether t (with defaults applied) is accepted by
// hashicorp/raft, which has hard lower bounds, requires Election >= Heartbeat, and
// does not accept a leader lease longer than Heartbeat.
func (t Timeouts) Validate() error {
	t = t.WithDefaults()

	cfg := hraft.DefaultConfig()
	cfg.LocalID = "validate"
	t.apply(cfg)
	if err := hraft.ValidateConfig(cfg); err != nil {
		return fmt.Errorf("raft timeouts (election %s, heartbeat %s, commit %s, leader lease %s): %w", t.Election, t.Heartbeat, t.Commit, t.LeaderLease, err)
	}
	return nil
}

// apply sets the timers on cfg. t must have its defaults applied.
func (t Timeouts) apply(cfg *hraft.Config) {
	cfg.ElectionTimeout = t.Election
	cfg.HeartbeatTimeout = t.Heartbeat
	cfg.CommitTimeout = t.Commit
	cfg.LeaderLeaseTimeout = t.LeaderLease
}
