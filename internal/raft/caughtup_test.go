package raft

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A replica that no leader has told a commit index does not know what is
// committed, so it cannot say it has applied it, whatever its own stats show.
// Heartbeats do not carry the index, so contact alone does not count.
func TestCaughtUpNeedsALeadersCommitIndex(t *testing.T) {
	r := newTestRaft(t, nopAppCore{}, true)
	require.Eventually(t, func() bool { return r.GetRaftStats().CommitIndex > 0 }, 10*time.Second, 10*time.Millisecond)
	stats := r.GetRaftStats()

	require.False(t, r.caughtUp(stats), "no leader has told this replica its commit index")

	r.leaderCommit.note(stats.CommitIndex)
	require.True(t, r.caughtUp(stats))

	// A leader that is ahead of what this replica has received means the log is
	// still arriving, even though everything received has been applied.
	r.leaderCommit.note(stats.CommitIndex + 100)
	require.False(t, r.caughtUp(stats))
}

func TestLeaderCommitOnlyMovesForward(t *testing.T) {
	var c leaderCommit
	c.note(5)
	c.note(3)
	c.note(0) // a heartbeat
	require.EqualValues(t, 5, c.index.Load())
	c.note(9)
	require.EqualValues(t, 9, c.index.Load())
}

// hraft counts an entry applied as soon as it is handed to the state machine's
// goroutine. A replica whose state machine is still busy with it is not caught
// up, whatever the stats say, and is once the state machine is done.
func TestCaughtUpWaitsForTheStateMachine(t *testing.T) {
	core := &blockingAppCore{started: make(chan struct{}), release: make(chan struct{})}
	r := newTestRaft(t, core, true)

	// Entries that need no applying (election noop, membership) do not hold a
	// quiet replica back. This replica leads, so it plays the follower that has
	// been told everything the leader has committed.
	caughtUp := func() bool {
		stats := r.GetRaftStats()
		r.leaderCommit.note(stats.CommitIndex)
		return r.caughtUp(stats)
	}
	require.Eventually(t, func() bool { return r.GetRaftStats().CommitIndex > 0 && caughtUp() }, 10*time.Second, 10*time.Millisecond)

	pending := r.Enqueue([]byte("x"), time.Second)
	select {
	case <-core.started:
	case <-time.After(5 * time.Second):
		t.Fatal("update never reached the FSM")
	}
	require.Eventually(t, func() bool {
		stats := r.GetRaftStats()
		return stats.CommitIndex > 0 && stats.AppliedIndex >= stats.CommitIndex
	}, 5*time.Second, 5*time.Millisecond, "hraft reports the entry as applied while the state machine is still in it")
	require.False(t, caughtUp(), "the state machine has not finished the entry")

	close(core.release)
	_, err := pending.Wait()
	require.NoError(t, err)
	require.Eventually(t, caughtUp, 5*time.Second, 5*time.Millisecond)
}
