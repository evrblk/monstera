package raft

import (
	"context"
	"time"

	hraft "github.com/hashicorp/raft"
)

// Errors callers can match with errors.Is without importing hashicorp/raft.
var (
	// ErrNotLeader is returned for an operation that needs the leader on a
	// replica that is a follower or a candidate.
	ErrNotLeader = hraft.ErrNotLeader

	// ErrLeadershipLost is returned for an operation that was in flight when
	// this replica stopped being the leader.
	ErrLeadershipLost = hraft.ErrLeadershipLost

	// ErrEnqueueTimeout is returned when the leader loop did not accept an
	// operation within the enqueue timeout.
	ErrEnqueueTimeout = hraft.ErrEnqueueTimeout

	// ErrShutdown is returned once the replica's Raft instance was shut down.
	ErrShutdown = hraft.ErrRaftShutdown
)

// CurrentTerm returns this replica's current Raft term. It is a cheap atomic
// read, unlike GetRaftStats, which builds the whole stats map. A new election
// always bumps the term, so two reads of the leader state with the same term
// in between belong to one uninterrupted leadership.
func (r *Raft) CurrentTerm() uint64 {
	return r.hraft.CurrentTerm()
}

// LeadershipSignal returns a channel that receives true when this replica
// becomes the leader and false when it stops being the leader. The channel has
// a one-element buffer and the latest transition wins, so a receiver can miss
// intermediate transitions and cannot tell "lost and regained" from "still
// leading". It is a wake-up only: re-read GetRaftState and CurrentTerm to learn
// the truth.
func (r *Raft) LeadershipSignal() <-chan bool {
	return r.hraft.LeaderCh()
}

// Barrier appends a barrier entry and waits until every entry committed before
// it has been applied to the FSM. enqueueTimeout bounds only how long the
// leader loop may take to accept the entry; ctx bounds the whole wait. On a
// follower or candidate it fails immediately with ErrNotLeader, and it fails
// with ErrLeadershipLost if leadership is lost while waiting. When ctx ends
// first, the barrier is abandoned: it still resolves at apply or step-down,
// which is harmless.
func (r *Raft) Barrier(ctx context.Context, enqueueTimeout time.Duration) error {
	f := r.hraft.Barrier(enqueueTimeout)
	done := make(chan error, 1)
	go func() { done <- f.Error() }()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// PendingUpdate is an update that was handed to the leader loop and is waiting
// to be committed and applied. Wait must be called exactly once.
type PendingUpdate struct {
	r      *Raft
	f      hraft.ApplyFuture
	start  time.Time
	waited bool
}

// Enqueue hands request to the leader loop and returns without waiting for it
// to be committed. enqueueTimeout bounds only how long the leader loop may take
// to accept the entry (hashicorp/raft's channel to the leader loop is
// unbuffered, so this can block while the loop is busy). A failed enqueue is
// reported by Wait, immediately.
func (r *Raft) Enqueue(request []byte, enqueueTimeout time.Duration) *PendingUpdate {
	// The clock starts before the enqueue, so a saturated leader loop shows up in
	// the apply duration.
	start := time.Now()
	return &PendingUpdate{
		r:     r,
		f:     r.hraft.Apply(request, enqueueTimeout),
		start: start,
	}
}

// Wait blocks until the update is committed and applied, or fails: with
// ErrNotLeader on a non-leader, ErrEnqueueTimeout if the leader loop never
// accepted it, and ErrLeadershipLost if leadership ends first. It returns the
// FSM's apply result.
func (p *PendingUpdate) Wait() (any, error) {
	if p.waited {
		panic("raft: PendingUpdate.Wait called twice")
	}
	p.waited = true

	err := p.f.Error()
	applyDuration.WithLabelValues(p.r.nodeId, p.r.applicationName, p.r.shardId, p.r.replicaId).Observe(time.Since(p.start).Seconds())
	if err != nil {
		applyErrorsTotal.WithLabelValues(p.r.nodeId, p.r.applicationName, p.r.shardId, p.r.replicaId, applyErrorReason(err)).Inc()
		return nil, err
	}
	return p.f.Response(), nil
}
