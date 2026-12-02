package testcore

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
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

// ObserveCounter reads the shard's counter row from the replica's local core
// through the host, as a worker does, and returns its value (0 if never written).
func ObserveCounter(host monstera.WorkerHost, core *InMemoryPlaygroundCore) (int, error) {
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
		return 0, err
	}
	n, _ := strconv.Atoi(current)
	return n, nil
}

// ObserverRecord collects what the observer workers of a test saw, by replica id.
// The observers record into a nil record without effect; a test reads from a
// record it created.
type ObserverRecord struct {
	mu     sync.Mutex
	starts map[string]int
	firsts map[string][]int
	lasts  map[string]int
	reads  map[string]int
}

// NewObserverRecord returns an empty record.
func NewObserverRecord() *ObserverRecord {
	return &ObserverRecord{
		starts: map[string]int{},
		firsts: map[string][]int{},
		lasts:  map[string]int{},
		reads:  map[string]int{},
	}
}

func (r *ObserverRecord) started(replicaId string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.starts[replicaId]++
}

func (r *ObserverRecord) observed(replicaId string, value int, first bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if first {
		r.firsts[replicaId] = append(r.firsts[replicaId], value)
	}
	r.lasts[replicaId] = value
	r.reads[replicaId]++
}

// Starts is how many instances were built for the replica.
func (r *ObserverRecord) Starts(replicaId string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.starts[replicaId]
}

// FirstReads is the value each instance of the replica saw on its first read, in
// start order.
func (r *ObserverRecord) FirstReads(replicaId string) []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int(nil), r.firsts[replicaId]...)
}

// Last is the value the replica's observer saw on its latest read.
func (r *ObserverRecord) Last(replicaId string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lasts[replicaId]
}

// Reads is how many reads the replica's observers completed.
func (r *ObserverRecord) Reads(replicaId string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reads[replicaId]
}

// ObserverSpec registers a read-only worker called name that runs on every
// replica and reads the shard's counter row from the replica's local core every
// interval, recording what it saw in rec (which may be nil).
func ObserverSpec(name string, core *InMemoryPlaygroundCore, interval time.Duration, rec *ObserverRecord) monstera.ShardWorkerSpec {
	return monstera.ShardWorkerSpec{
		Name:      name,
		Placement: monstera.PlacementEveryReplica,
		New: func(host monstera.WorkerHost) monstera.ShardWorker {
			replicaId := host.ReplicaId()
			rec.started(replicaId)
			first := true
			return monstera.RunEvery(interval, 5*time.Second, func(ctx context.Context) error {
				value, err := ObserveCounter(host, core)
				if err != nil {
					return err
				}
				rec.observed(replicaId, value, first)
				first = false
				return nil
			})
		},
	}
}
