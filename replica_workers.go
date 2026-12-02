package monstera

import (
	"context"
	"log/slog"
	"time"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
	"github.com/evrblk/monstera/internal/shardworker"
)

// replicaWorkerBackend presents a replica to the shard worker machinery.
type replicaWorkerBackend struct {
	r *replica
}

var _ shardworker.Backend = replicaWorkerBackend{}

func (b replicaWorkerBackend) Ids() shardworker.Ids {
	return shardworker.Ids{Node: b.r.nodeId, Application: b.r.applicationName, Shard: b.r.shardId, Replica: b.r.replicaId}
}

func (b replicaWorkerBackend) RaftState() raft.RaftState { return b.r.raft.GetRaftState() }

func (b replicaWorkerBackend) RaftTerm() uint64 { return b.r.raft.CurrentTerm() }

func (b replicaWorkerBackend) LeaderSignal() <-chan bool { return b.r.raft.LeadershipSignal() }

func (b replicaWorkerBackend) Barrier(ctx context.Context, enqueueTimeout time.Duration) error {
	return b.r.raft.Barrier(ctx, enqueueTimeout)
}

// CaughtUp reports whether this replica has heard from a leader and its core has
// applied everything the replica knows to be committed; see raft.Raft.CaughtUp.
func (b replicaWorkerBackend) CaughtUp() bool { return b.r.raft.CaughtUp() }

func (b replicaWorkerBackend) LoadPhase() cluster.ShardState { return b.r.loadPhase() }

func (b replicaWorkerBackend) Frozen() bool { return b.r.frozenAt() > 0 }

func (b replicaWorkerBackend) IsRemoved() bool { return b.r.isRemoved() }

func (b replicaWorkerBackend) EnqueueUpdate(phase cluster.ShardState, request []byte, shardKey cluster.ShardKey, hasShardKey bool, enqueueTimeout time.Duration) shardworker.UpdateWaiter {
	return pendingUpdateWaiter{b.r.update(phase, request, shardKey, hasShardKey, enqueueTimeout)}
}

func (b replicaWorkerBackend) ReadLocal(fn func(log *slog.Logger) error) error {
	return b.r.readLocal(fn)
}

func (b replicaWorkerBackend) LeadershipTransfer() error { return b.r.LeadershipTransfer() }

// pendingUpdateWaiter exposes a replica's pending update as the response bytes
// the worker machinery works with.
type pendingUpdateWaiter struct {
	p *pendingUpdate
}

func (w pendingUpdateWaiter) Wait() ([]byte, uint64, error) {
	resp, index, err := w.p.wait()
	if err != nil || resp == nil {
		return nil, index, err
	}
	return resp.Data, index, nil
}
