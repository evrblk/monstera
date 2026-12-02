package raft

import "sync/atomic"

// leaderCommit is the highest commit index any leader has told this replica, in
// an AppendEntries that carries one. Heartbeats do not carry it.
type leaderCommit struct {
	index atomic.Uint64
}

// note records the commit index of an AppendEntries message.
func (c *leaderCommit) note(index uint64) {
	for {
		current := c.index.Load()
		if index <= current || c.index.CompareAndSwap(current, index) {
			return
		}
	}
}

// CaughtUp reports whether a replica that does not lead has learned what the
// leader has committed and applied all of it. It is how such a replica tells that
// its core is not an empty or half replayed copy of the shard. It builds hraft's
// whole stats map and may read log entries, so ask it only while waiting for the
// answer to turn true.
//
// Three things have to hold, and each closes a gap the one before leaves open:
//
//   - A leader has told the replica its commit index, and the replica's own commit
//     index has reached it, so the whole log up to there has been received. A
//     restarted follower knows no commit index at all until a replication message
//     arrives: heartbeats set hraft's last contact time but carry no commit index,
//     so "heard from the leader" says nothing about what is committed. And a
//     follower far behind learns the leader's commit index from the first message
//     but receives the entries in batches.
//   - hraft considers all of those entries applied, which it does as soon as it
//     has handed them to the state machine's goroutine.
//   - The state machine has finished them. hraft's documentation says its applied
//     index may run ahead of the state machine, and after a restart it does, while
//     the whole log tail is replayed, so the state machine's own progress decides.
func (r *Raft) CaughtUp() bool {
	return r.caughtUp(r.GetRaftStats())
}

func (r *Raft) caughtUp(stats RaftStats) bool {
	learned := r.leaderCommit.index.Load()
	if learned == 0 || stats.CommitIndex < learned || stats.AppliedIndex < stats.CommitIndex {
		return false
	}
	return r.stateMachineHasApplied(stats.CommitIndex, stats.LastSnapshotIndex)
}

// stateMachineHasApplied reports whether the state machine has applied every
// command entry up to index through. Entries up to the snapshot index are part of
// the state the snapshot restored, and entries the state machine does not see
// (membership changes, barriers, noops) need no applying, so only command
// entries between the two decide, and the first one found settles the question.
func (r *Raft) stateMachineHasApplied(through, snapshotIndex uint64) bool {
	floor := max(r.fsm.applied.Load(), snapshotIndex)
	for index := floor + 1; index <= through; index++ {
		entry, err := r.GetLogEntry(index)
		if err != nil || entry.IsCommand {
			return false
		}
	}
	return true
}
