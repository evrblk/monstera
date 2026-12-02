package monstera

import (
	"context"
	"log/slog"
	"time"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/shardworker"
)

var (
	// ErrWorkerHalted is returned to a shard worker for an operation that is no
	// longer allowed: its instance was stopped, the shard is no longer ACTIVE,
	// or the replica is being removed. It is an ordinary stop signal, never a
	// failure of the worker.
	ErrWorkerHalted = shardworker.ErrWorkerHalted

	// ErrNotLeader is returned to a shard worker that tried to propose an update
	// from a replica that is not (or is no longer, or not in the same term) the
	// leader of its shard.
	ErrNotLeader = shardworker.ErrNotLeader

	// ErrWorkerReadOnly is returned by WorkerHost.Propose to a worker that runs on
	// every replica (PlacementEveryReplica). Such a worker only observes its
	// replica; a worker that changes the shard's state runs on the leader. It is
	// returned on every replica, the leader's included, so a mistake shows up in
	// the first test and not only on followers.
	ErrWorkerReadOnly = shardworker.ErrWorkerReadOnly

	// ErrReplicaFatal is returned by WorkerHost.ReadLocal when the core failed
	// the read with an internal error or a panic. The replica shuts itself down,
	// exactly as it does for a client read, and the worker is not restarted.
	ErrReplicaFatal = shardworker.ErrReplicaFatal
)

// ShardWorker is background work for one shard. By default it runs on the
// shard's Raft leader; see WorkerPlacement for the alternative.
//
// A worker is outside the replicated state machine: it is not replayed, holds
// no authoritative state, and may use the wall clock, randomness and external
// calls. It changes its shard only by proposing updates through the shard's
// Raft group (WorkerHost.Propose), exactly as a client would, so every update
// it proposes must tolerate being applied twice or alongside another writer
// (see docs/core-implementation.md).
type ShardWorker interface {
	// Run blocks until ctx is cancelled. ctx is cancelled when the replica stops
	// leading (a leader worker only), the shard leaves ACTIVE, the replica is
	// removed or the node stops; context.Cause(ctx) is a StopCause saying which.
	// Run must return promptly after that. Returning before ctx is cancelled,
	// with or without an error, counts as a failure and the worker is restarted
	// with backoff.
	Run(ctx context.Context) error
}

// StopCause is the cause of a worker context and, verbatim, the `reason` label of
// the worker exit metric. It is one vocabulary: the metric adds only the reasons
// "error", "panic" and "returned" for exits the worker chose itself. It is an
// error, so context.Cause(ctx) returns it: assert it with
// `cause, ok := context.Cause(ctx).(monstera.StopCause)`.
type StopCause = shardworker.StopCause

const (
	// StopLeadershipLost means the replica's Raft state left Leader. Only a leader
	// worker is stopped for it.
	StopLeadershipLost = shardworker.StopLeadershipLost
	// StopTermChanged means the replica is leader again (or still) but in a later
	// term than the one the worker started in. Only a leader worker is stopped for
	// it.
	StopTermChanged = shardworker.StopTermChanged
	// StopShardInactive means the shard's phase is not ACTIVE (splitting,
	// activating, inactive) or the shard is frozen by a split cutoff.
	StopShardInactive = shardworker.StopShardInactive
	// StopNodeStopping means the node is shutting down.
	StopNodeStopping = shardworker.StopNodeStopping
	// StopReplicaRemoved means the replica is being removed from the node.
	StopReplicaRemoved = shardworker.StopReplicaRemoved
	// StopReplicaFailed means a core read panicked and the replica shut itself
	// down (or, for a worker on every replica, that the replica's Raft stopped).
	StopReplicaFailed = shardworker.StopReplicaFailed
	// StopStalled means the worker reported no progress for WorkerStallTimeout.
	StopStalled = shardworker.StopStalled
)

// WorkerHost is what the framework gives a worker factory: the untyped,
// bytes-in/bytes-out view of one worker instance on one replica. Generated code
// wraps it into typed readers and updaters. There is one host per instance, and
// it stops working (ErrWorkerHalted) once its instance is stopped.
type WorkerHost interface {
	// Shard returns a copy of the shard this worker runs for: its id and its
	// immutable key bounds. State is ACTIVE while the worker runs.
	Shard() *cluster.Shard

	// ReplicaId returns the id of the replica this instance runs on. A worker on
	// every replica uses it to name what it does outside the shard per replica.
	ReplicaId() string

	// Logger returns the logger for this worker instance, tagged with the
	// replica and worker name. It is the node's diagnostic log, not the core
	// log, which belongs to the replicated state machine.
	Logger() *slog.Logger

	// ReadLocal runs fn under the core's read lock with a per-call core logger,
	// exactly as a client read does: the core log is flushed, read metrics are
	// recorded, and a failure of fn is fatal. fn must be a call into the core and
	// nothing else, because it holds the core's read lock: removing the replica
	// waits for it, for at most NodeConfig.WorkerStopTimeout. It must return only
	// internal errors; application errors belong in the response it builds. If fn fails or
	// panics the replica shuts itself down and ReadLocal returns ErrReplicaFatal;
	// the worker never sees the panic. If this instance was halted, or the
	// replica is being removed or its core is already closed, it returns
	// ErrWorkerHalted.
	//
	// Reads are served from this replica's local state. They are hints: carry the
	// conditions a decision relied on into the update that acts on them.
	ReadLocal(fn func(log *slog.Logger) error) error

	// Propose submits an update through the shard's Raft group and returns the
	// core's response bytes. It fails with ErrWorkerHalted once this instance
	// was stopped, the shard left ACTIVE or the replica is being removed, and
	// with ErrNotLeader when this replica no longer leads in
	// the term the worker started in. If ctx ends (or the instance is stopped)
	// while the update is in flight its outcome is unknown, as for any client
	// update. hasKey is false for shard-wide, unsharded updates.
	//
	// A worker that runs on every replica (PlacementEveryReplica) cannot propose:
	// Propose returns ErrWorkerReadOnly.
	Propose(ctx context.Context, rpcRequest []byte, key cluster.ShardKey, hasKey bool) ([]byte, error)

	// Progress records that the worker is alive and making progress. A worker that
	// has reported progress at least once and then stops reporting for
	// WorkerStallTimeout is stopped and restarted. RunEvery reports progress on
	// its own.
	Progress()
}

// WorkerPlacement says on which replicas of a shard a worker runs.
type WorkerPlacement int

const (
	// PlacementLeader runs one instance per shard, on the shard's Raft leader,
	// exactly while it leads. The instance starts after a Raft barrier, is pinned
	// to the leader's term, and is the only kind of worker that changes the shard:
	// its updates go through a gate that rejects them after leadership moves. It
	// is the zero value.
	PlacementLeader WorkerPlacement = iota

	// PlacementEveryReplica runs one instance on every serving replica of the
	// shard, whether it leads or not, for as long as the shard is ACTIVE. It does
	// not follow leadership: a failover starts and stops nothing. A follower's
	// instance starts once the replica has heard from a leader and applied
	// everything it knows to be committed. Such a worker only observes: it reads
	// its replica's local state, which on a follower trails the leader like any
	// follower read, and Propose returns ErrWorkerReadOnly.
	PlacementEveryReplica
)

// WorkerOption configures how a shard worker is registered with a core. Generated
// registration functions take them after the worker's factory.
type WorkerOption func(*WorkerSettings)

// WorkerSettings is what a list of WorkerOptions amounts to.
type WorkerSettings struct {
	// Placement says on which replicas of the shard the worker runs.
	Placement WorkerPlacement
}

// ApplyWorkerOptions folds opts, in order, over the defaults: a worker with no
// options runs on the shard's leader. It is used by generated code.
func ApplyWorkerOptions(opts ...WorkerOption) WorkerSettings {
	var settings WorkerSettings
	for _, opt := range opts {
		opt(&settings)
	}
	return settings
}

// OnLeader runs the worker on the shard's Raft leader only (PlacementLeader). It is
// the default, so it is only needed to say so explicitly or to override an earlier
// option.
func OnLeader() WorkerOption {
	return func(s *WorkerSettings) { s.Placement = PlacementLeader }
}

// OnEveryReplica runs the worker on every replica of the shard, leader or not
// (PlacementEveryReplica). Such a worker only observes: its updater fails with
// ErrWorkerReadOnly, which ends a worker built on RunEvery.
func OnEveryReplica() WorkerOption {
	return func(s *WorkerSettings) { s.Placement = PlacementEveryReplica }
}

// ShardWorkerSpec registers one named worker of a core.
type ShardWorkerSpec struct {
	// Name identifies the worker within its core, across both placements: it names
	// the worker in metrics, and in NodeConfig.DisabledShardWorkers.
	// It must be non-empty and contain only letters, digits, '_' and '-'.
	Name string

	// Placement says on which replicas of the shard the worker runs. The zero
	// value is PlacementLeader.
	Placement WorkerPlacement

	// New builds a fresh worker instance. It is called on the supervisor
	// goroutine at every worker start, after the node is ready, so it must be
	// cheap and must not block or do I/O. Build shared dependencies (clients,
	// connection pools) once, outside it, and capture them.
	New func(host WorkerHost) ShardWorker
}

// ShardWorkerSource is implemented by an ApplicationCore (usually its generated
// adapter) that has background workers. The node runs one supervisor per
// returned worker on every replica of the core; the worker's placement decides on
// which of them an instance runs.
type ShardWorkerSource interface {
	ShardWorkers() []ShardWorkerSpec
}

// RunEvery returns the common worker shape: every interval it runs fn under a
// context bounded by tickTimeout.
//
// Ticks never overlap and never burst to catch up: the next one is scheduled
// interval (±10 % jitter) after the previous one ended. The first tick is
// delayed by a random duration in [0, interval) so a node that gains many
// leaderships at once does not run all their first ticks at once. An error from
// fn is logged and counted and the loop continues, except ErrWorkerReadOnly: a
// worker that runs on every replica and tries to write is misplaced, no retry can
// help, and a failing tick would make it look alive, so the worker ends with the
// error and is restarted with backoff, which every metric and replica state
// shows. RunEvery marks progress at the start and the end of every tick, and is idle in between, so a tick that
// hangs is caught by stall detection (keep WorkerStallTimeout above the tick
// timeout), a tick that fails quickly is not, and a long interval is never
// mistaken for a stall.
func RunEvery(interval, tickTimeout time.Duration, fn func(ctx context.Context) error) ShardWorker {
	return shardworker.RunEvery(interval, tickTimeout, fn)
}

// The shard worker machinery lives in internal/shardworker and declares its own
// small Worker and Host interfaces (it cannot import this package). They must
// stay the same method sets as the public ones, or the conversions below stop
// compiling.
var (
	_ shardworker.Worker = ShardWorker(nil)
	_ ShardWorker        = shardworker.Worker(nil)
	_ shardworker.Host   = WorkerHost(nil)
	_ WorkerHost         = shardworker.Host(nil)
)

// workerPlacement converts a public placement for the machinery. An unknown value
// stays unknown, so that validation rejects it.
func workerPlacement(p WorkerPlacement) shardworker.Placement {
	switch p {
	case PlacementLeader:
		return shardworker.PlacementLeader
	case PlacementEveryReplica:
		return shardworker.PlacementEveryReplica
	default:
		return shardworker.Placement(-1)
	}
}

// workerSpecs converts a core's worker registrations for the machinery.
func workerSpecs(specs []ShardWorkerSpec) []shardworker.Spec {
	out := make([]shardworker.Spec, len(specs))
	for i, spec := range specs {
		out[i] = shardworker.Spec{Name: spec.Name, Placement: workerPlacement(spec.Placement)}
		if spec.New != nil {
			factory := spec.New
			out[i].New = func(host shardworker.Host) shardworker.Worker { return factory(host) }
		}
	}
	return out
}

// validateCoreWorkers checks the shard workers a core registers, if it has any.
func validateCoreWorkers(core ApplicationCore) error {
	if src, ok := core.(ShardWorkerSource); ok {
		return shardworker.ValidateSpecs(workerSpecs(src.ShardWorkers()))
	}
	return nil
}
