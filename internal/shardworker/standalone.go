package shardworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/evrblk/monstera/cluster"
)

const (
	standaloneBackoffMin   = time.Second
	standaloneBackoffMax   = 30 * time.Second
	standaloneStopTimeout  = 10 * time.Second
	standaloneBackoffReset = 2 * standaloneBackoffMax
)

// StandaloneShard describes one shard of a deployment without Raft, for
// StandaloneWorkers: the single process owns the shard, so it is always led and
// ACTIVE, and updates are applied in place.
type StandaloneShard struct {
	// Shard is the shard's id and key bounds.
	Shard *cluster.Shard

	// ReplicaId is the id of the one replica of the shard, as workers see it.
	ReplicaId string

	// Specs are the workers to run for the shard.
	Specs []Spec

	// Propose applies an update synchronously, serialized with every other write
	// to the shard, and returns the core's response bytes. It receives the same
	// bytes a replicated update carries.
	Propose func(ctx context.Context, rpcRequest []byte, key cluster.ShardKey, hasKey bool) ([]byte, error)

	// ReadLocal runs fn as a core read, serialized against writes as a normal read
	// is, with the core logger fn expects.
	ReadLocal func(fn func(log *slog.Logger) error) error
}

// StandaloneWorkers runs shard workers for in-process, single-replica
// deployments such as the nonclustered stubs: there is no leadership to follow
// and the one replica is every placement at once, so every worker runs from Start
// until Stop, and a worker that fails is restarted with backoff. It is not used by clustered nodes, whose workers are
// supervised against Raft leadership.
type StandaloneWorkers struct {
	logger *slog.Logger

	mu      sync.Mutex
	shards  []StandaloneShard
	started bool
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewStandaloneWorkers creates an empty runner logging to logger, or to
// slog.Default() if logger is nil.
func NewStandaloneWorkers(logger *slog.Logger) *StandaloneWorkers {
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &StandaloneWorkers{logger: logger, ctx: ctx, cancel: cancel}
}

// Add registers the workers of one shard. It must be called before Start.
func (w *StandaloneWorkers) Add(s StandaloneShard) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		panic("monstera: StandaloneWorkers.Add after Start")
	}
	w.shards = append(w.shards, s)
}

// Start launches every registered worker. Calling it again is a no-op.
func (w *StandaloneWorkers) Start() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return
	}
	w.started = true

	for _, s := range w.shards {
		for _, spec := range s.Specs {
			w.wg.Add(1)
			go w.run(s, spec)
		}
	}
}

// Stop cancels every worker and waits up to ten seconds for them to return. A
// worker that ignores its context is abandoned. Calling it again is a no-op.
func (w *StandaloneWorkers) Stop() {
	w.cancel()

	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(standaloneStopTimeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		w.logger.Error("shard workers did not stop in time; abandoning them", "timeout", standaloneStopTimeout)
	}
}

// run keeps one worker alive until Stop.
func (w *StandaloneWorkers) run(s StandaloneShard, spec Spec) {
	defer w.wg.Done()

	logger := w.logger.With("shard", s.Shard.Id, "worker", spec.Name)
	var backoff time.Duration
	for w.ctx.Err() == nil {
		host := &standaloneHost{
			ctx:      w.ctx,
			shard:    s,
			logger:   logger,
			readOnly: spec.Placement == PlacementEveryReplica,
		}
		startedAt := time.Now()
		err := w.runOnce(host, spec, logger)

		if w.ctx.Err() != nil {
			return
		}
		if host.fatal.Load() {
			logger.Error("shard worker stopped for good: a core read failed fatally", "error", err)
			return
		}
		logger.Warn("shard worker ended; restarting", "error", err)

		if time.Since(startedAt) >= standaloneBackoffReset || backoff == 0 {
			backoff = standaloneBackoffMin
		} else {
			backoff = min(2*backoff, standaloneBackoffMax)
		}
		timer := time.NewTimer(backoff)
		select {
		case <-w.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// runOnce builds and runs one instance, containing a panic in either step.
func (w *StandaloneWorkers) runOnce(host *standaloneHost, spec Spec, logger *slog.Logger) (err error) {
	defer func() {
		if p := recover(); p != nil {
			logger.Error("shard worker panicked", "panic", p, "stack", string(debug.Stack()))
			err = fmt.Errorf("worker panicked: %v", p)
		}
	}()

	worker := spec.New(host)
	if worker == nil {
		return errors.New("worker factory returned nil")
	}
	ctx := context.WithValue(w.ctx, workerRunInfoKey{}, &workerRunInfo{
		progress: func() {},
		tick:     func(string, error) {},
		logger:   logger,
		clock:    RealClock{},
	})
	return worker.Run(ctx)
}

// standaloneHost is the Host of a worker in a deployment without Raft.
type standaloneHost struct {
	ctx    context.Context
	shard  StandaloneShard
	logger *slog.Logger
	fatal  atomic.Bool
	// readOnly is set for a worker that runs on every replica: it never proposes,
	// here or in a cluster.
	readOnly bool
}

var _ Host = (*standaloneHost)(nil)

func (h *standaloneHost) Shard() *cluster.Shard {
	s := proto.Clone(h.shard.Shard).(*cluster.Shard)
	s.State = cluster.ShardState_SHARD_STATE_ACTIVE
	return s
}

func (h *standaloneHost) ReplicaId() string { return h.shard.ReplicaId }

func (h *standaloneHost) Logger() *slog.Logger { return h.logger }

func (h *standaloneHost) Progress() {}

func (h *standaloneHost) ReadLocal(fn func(log *slog.Logger) error) (err error) {
	if h.ctx.Err() != nil {
		return ErrWorkerHalted
	}
	defer func() {
		if p := recover(); p != nil {
			h.logger.Error("panic in core read from a shard worker", "panic", p, "stack", string(debug.Stack()))
			h.fatal.Store(true)
			err = fmt.Errorf("%w: %v", ErrReplicaFatal, p)
		}
	}()
	if err := h.shard.ReadLocal(fn); err != nil {
		h.fatal.Store(true)
		return fmt.Errorf("%w: %v", ErrReplicaFatal, err)
	}
	return nil
}

func (h *standaloneHost) Propose(ctx context.Context, rpcRequest []byte, key cluster.ShardKey, hasKey bool) ([]byte, error) {
	if h.readOnly {
		return nil, ErrWorkerReadOnly
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if h.ctx.Err() != nil {
		return nil, ErrWorkerHalted
	}
	return h.shard.Propose(ctx, rpcRequest, key, hasKey)
}
