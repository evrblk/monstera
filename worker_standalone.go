package monstera

import (
	"context"
	"log/slog"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/shardworker"
)

// StandaloneShard describes one shard of a deployment without Raft, for
// StandaloneWorkers: the single process owns the shard, so it is always led and
// ACTIVE, and updates are applied in place. Its one replica is both the leader and
// every replica, so workers of either placement run there.
type StandaloneShard struct {
	// Shard is the shard's id and key bounds.
	Shard *cluster.Shard

	// ReplicaId is the id of the shard's one replica, as workers see it.
	ReplicaId string

	// Specs are the workers to run for the shard.
	Specs []ShardWorkerSpec

	// Propose applies an update synchronously, serialized with every other write
	// to the shard, and returns the core's response bytes. It receives the same
	// bytes a replicated update carries.
	Propose func(ctx context.Context, rpcRequest []byte, key cluster.ShardKey, hasKey bool) ([]byte, error)

	// ReadLocal runs fn as a core read, serialized against writes as a normal read
	// is, with the core logger fn expects.
	ReadLocal func(fn func(log *slog.Logger) error) error
}

// StandaloneWorkers runs shard workers for in-process, single-replica
// deployments such as the nonclustered stubs: there is no leadership to follow,
// so every worker runs from Start until Stop, and a worker that fails is
// restarted with backoff. It is used by generated code; clustered nodes
// supervise their workers against Raft leadership instead.
type StandaloneWorkers struct {
	runner *shardworker.StandaloneWorkers
}

// NewStandaloneWorkers creates an empty runner logging to logger, or to
// slog.Default() if logger is nil.
func NewStandaloneWorkers(logger *slog.Logger) *StandaloneWorkers {
	return &StandaloneWorkers{runner: shardworker.NewStandaloneWorkers(logger)}
}

// Add registers the workers of one shard. It must be called before Start.
func (w *StandaloneWorkers) Add(s StandaloneShard) {
	w.runner.Add(shardworker.StandaloneShard{
		Shard:     s.Shard,
		ReplicaId: s.ReplicaId,
		Specs:     workerSpecs(s.Specs),
		Propose:   s.Propose,
		ReadLocal: s.ReadLocal,
	})
}

// Start launches every registered worker. Calling it again is a no-op.
func (w *StandaloneWorkers) Start() { w.runner.Start() }

// Stop cancels every worker and waits up to ten seconds for them to return. A
// worker that ignores its context is abandoned. Calling it again is a no-op.
func (w *StandaloneWorkers) Stop() { w.runner.Stop() }
