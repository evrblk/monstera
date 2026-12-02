// Package shardworker runs shard workers: background work that executes on the
// Raft leader of a shard, outside the replicated state machine, and proposes
// updates through the shard's own Raft group.
//
// It holds the machinery: a supervisor per (replica, worker) that follows
// leadership and the shard's phase, the gate every proposal passes, stuck and
// stalled worker handling, metrics, and a runner for deployments without Raft.
// The monstera package re-exports the public contract (ShardWorker, WorkerHost,
// StopCause, RunEvery, ...) and wires nodes and replicas to this package through
// the Backend interface; nothing here knows about nodes or cores.
package shardworker

import (
	"context"
	"errors"
	"log/slog"

	"github.com/evrblk/monstera/cluster"
)

var (
	// ErrWorkerHalted is returned for an operation that is no longer allowed
	// because the worker's instance was stopped, the shard is not ACTIVE or the
	// replica is being removed.
	ErrWorkerHalted = errors.New("shard worker was halted")

	// ErrNotLeader is returned for a proposal from a replica that is not (or is
	// no longer, or not in the same term) the leader of its shard.
	ErrNotLeader = errors.New("replica is not the leader of its shard")

	// ErrReplicaFatal is returned by Host.ReadLocal when a core read failed fatally
	// and the replica shut itself down.
	ErrReplicaFatal = errors.New("replica shut down after a fatal core error")

	// ErrWorkerReadOnly is returned for a proposal from a worker whose placement
	// does not allow writes: a worker that runs on every replica only observes its
	// replica.
	ErrWorkerReadOnly = errors.New("shard worker runs on every replica and is read-only")

	// ErrShardFrozen is the result of an update that was committed after the
	// shard froze at a split cutoff. Node-side re-routing matches on its message
	// when it comes back over a transport, so keep the text stable.
	ErrShardFrozen = errors.New("shard is frozen by a split cutoff")
)

// Worker is background work for one shard.
type Worker interface {
	// Run blocks until ctx is cancelled; context.Cause(ctx) is a StopCause.
	Run(ctx context.Context) error
}

// StopCause is the cause of a worker context and, verbatim, the reason label of
// the worker exit metric.
type StopCause string

// Error makes a StopCause usable as a context cancellation cause.
func (c StopCause) Error() string { return string(c) }

// The causes a worker is stopped for. The exit metric adds "error", "panic" and
// "returned" for exits the worker chose itself.
const (
	StopLeadershipLost StopCause = "leadership_lost"
	StopTermChanged    StopCause = "term_changed"
	StopShardInactive  StopCause = "shard_inactive"
	StopNodeStopping   StopCause = "node_stopping"
	StopReplicaRemoved StopCause = "replica_removed"
	StopReplicaFailed  StopCause = "replica_failed"
	StopStalled        StopCause = "stalled"
)

// stopDisabled is why a worker the node was configured not to run is not wanted.
// Such a worker never starts, so no worker context ever carries it and it has no
// public name.
const stopDisabled StopCause = "disabled"

// Placement says on which replicas of a shard a worker runs. It mirrors
// monstera.WorkerPlacement, which documents it.
type Placement int

const (
	// PlacementLeader runs one instance per shard, on the Raft leader, exactly
	// while it leads. It is the zero value.
	PlacementLeader Placement = iota
	// PlacementEveryReplica runs one instance on every serving replica of the
	// shard, independent of leadership, and never proposes.
	PlacementEveryReplica
)

// String is the placement's metric label and its name in replica states.
func (p Placement) String() string {
	switch p {
	case PlacementLeader:
		return "leader"
	case PlacementEveryReplica:
		return "replica"
	default:
		return "unknown"
	}
}

// Host is what a worker factory gets: the untyped view of one worker instance on
// one replica. It has the method set of monstera.WorkerHost, which documents it.
type Host interface {
	Shard() *cluster.Shard
	ReplicaId() string
	Logger() *slog.Logger
	ReadLocal(fn func(log *slog.Logger) error) error
	Propose(ctx context.Context, rpcRequest []byte, key cluster.ShardKey, hasKey bool) ([]byte, error)
	Progress()
}

// Spec registers one named worker of a core.
type Spec struct {
	// Name identifies the worker within its core.
	Name string

	// Placement says on which replicas of the shard the worker runs.
	Placement Placement

	// New builds a fresh worker instance, on the supervisor goroutine, at every
	// start.
	New func(host Host) Worker
}
