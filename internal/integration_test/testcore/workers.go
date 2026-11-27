package testcore

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/utils"
)

// workerCore is an application core that also carries shard workers.
type workerCore struct {
	monstera.ApplicationCore
	specs []monstera.ShardWorkerSpec
}

var _ monstera.ShardWorkerSource = (*workerCore)(nil)

func (c *workerCore) ShardWorkers() []monstera.ShardWorkerSpec { return c.specs }

// WithWorkers returns core extended with the given shard workers, so the node
// runs them on every replica of the core.
func WithWorkers(core monstera.ApplicationCore, specs ...monstera.ShardWorkerSpec) monstera.ApplicationCore {
	return &workerCore{ApplicationCore: core, specs: specs}
}

// KeyInShard returns the smallest logical playground key whose shard key lies in
// [lower, upper], i.e. a key the shard owns.
func KeyInShard(lower, upper cluster.ShardKey) uint64 {
	for k := uint64(1); ; k++ {
		sk := utils.GetShardKey(utils.ConcatBytes(k))
		if sk >= lower && sk <= upper {
			return k
		}
	}
}

// CounterValue returns the value of the shard's counter row as held by core, 0
// if it was never written.
func CounterValue(core *InMemoryPlaygroundCore, shard *cluster.Shard) int {
	resp, err := core.Read(createKeyBytes(KeyInShard(shard.LowerKey(), shard.UpperKey())), slog.Default())
	if err != nil || len(resp.Data) == 0 {
		return 0
	}
	n, _ := strconv.Atoi(string(resp.Data))
	return n
}

// CounterTick is one step of the counter worker: it reads the shard's counter row
// from the local core and proposes the incremented value through the host.
func CounterTick(ctx context.Context, host monstera.WorkerHost, core *InMemoryPlaygroundCore) error {
	shard := host.Shard()
	key := KeyInShard(shard.LowerKey(), shard.UpperKey())

	var current string
	err := host.ReadLocal(func(log *slog.Logger) error {
		resp, err := core.Read(createKeyBytes(key), log)
		if err != nil {
			return err
		}
		current = string(resp.Data)
		return nil
	})
	if err != nil {
		return err
	}

	n, _ := strconv.Atoi(current)
	_, err = host.Propose(ctx, createRequestBytes(key, strconv.Itoa(n+1)), utils.GetShardKey(utils.ConcatBytes(key)), true)
	return err
}

// CounterSpec registers a worker called name that runs CounterTick every
// interval against core.
func CounterSpec(name string, core *InMemoryPlaygroundCore, interval time.Duration) monstera.ShardWorkerSpec {
	return monstera.ShardWorkerSpec{
		Name: name,
		New: func(host monstera.WorkerHost) monstera.ShardWorker {
			return monstera.RunEvery(interval, 5*time.Second, func(ctx context.Context) error {
				return CounterTick(ctx, host, core)
			})
		},
	}
}
