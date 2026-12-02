package shardworker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
)

// fakeBackend is a scriptable replica for the worker machinery: raft state,
// term, phase and flags are plain atomics the test flips, and every call that
// would reach Raft is recorded.
type fakeBackend struct {
	id Ids

	state   atomic.Int32 // raft.RaftState
	term    atomic.Uint64
	phase   atomic.Int32 // cluster.ShardState
	frozenF atomic.Bool
	removed atomic.Bool

	signal chan bool

	// barrierFn replaces the default instant barrier when set.
	barrierFn func(ctx context.Context) error
	barriers  atomic.Int32

	// caughtUp is what CaughtUp reports for a replica that does not lead;
	// caughtUpCalls counts the questions asked.
	caughtUp      atomic.Bool
	caughtUpCalls atomic.Int32

	// enqueuedPhases records the phase each enqueued update was routed under.
	enqueueMu       sync.Mutex
	enqueuedPhases  []cluster.ShardState
	enqueueFn       func() UpdateWaiter
	enqueuedCounter atomic.Int32

	readFn func(fn func(log *slog.Logger) error) error

	// transfers counts leadership hand-offs. By default a transfer moves
	// leadership away (the replica becomes a follower); transferKeepsLeadership
	// makes it a no-op, and transferErr makes it fail.
	transfers               atomic.Int32
	transferKeepsLeadership atomic.Bool
	transferErr             error

	// flipPhaseAfterFirstLoad makes every phase load after the first return
	// SPLITTING, to catch code that loads the phase twice for one proposal.
	flipPhaseAfterFirstLoad bool
	phaseLoads              atomic.Int32
}

var _ Backend = (*fakeBackend)(nil)

// fakeBackendSeq makes every fake's replica id unique, so cumulative metrics
// never leak between tests (or between -count iterations of one test).
var fakeBackendSeq atomic.Int64

func newFakeBackend(t *testing.T) *fakeBackend {
	t.Helper()
	b := &fakeBackend{
		id:     Ids{Node: "n1", Application: "app", Shard: "s1", Replica: fmt.Sprintf("%s-%d", t.Name(), fakeBackendSeq.Add(1))},
		signal: make(chan bool, 1),
	}
	b.state.Store(int32(raft.Follower))
	b.term.Store(1)
	b.phase.Store(int32(cluster.ShardState_SHARD_STATE_ACTIVE))
	return b
}

func (b *fakeBackend) becomeLeader() {
	b.state.Store(int32(raft.Leader))
	select {
	case b.signal <- true:
	default:
	}
}

func (b *fakeBackend) loseLeadership() {
	b.state.Store(int32(raft.Follower))
	select {
	case b.signal <- false:
	default:
	}
}

func (b *fakeBackend) Ids() Ids                  { return b.id }
func (b *fakeBackend) RaftState() raft.RaftState { return raft.RaftState(b.state.Load()) }
func (b *fakeBackend) RaftTerm() uint64          { return b.term.Load() }
func (b *fakeBackend) LeaderSignal() <-chan bool { return b.signal }
func (b *fakeBackend) LoadPhase() cluster.ShardState {
	n := b.phaseLoads.Add(1)
	if b.flipPhaseAfterFirstLoad && n > 1 {
		return cluster.ShardState_SHARD_STATE_SPLITTING
	}
	return cluster.ShardState(b.phase.Load())
}
func (b *fakeBackend) Frozen() bool    { return b.frozenF.Load() }
func (b *fakeBackend) IsRemoved() bool { return b.removed.Load() }

func (b *fakeBackend) Barrier(ctx context.Context, EnqueueTimeout time.Duration) error {
	b.barriers.Add(1)
	if b.barrierFn != nil {
		return b.barrierFn(ctx)
	}
	if b.RaftState() != raft.Leader {
		return raft.ErrNotLeader
	}
	return nil
}

func (b *fakeBackend) CaughtUp() bool {
	b.caughtUpCalls.Add(1)
	return b.caughtUp.Load()
}

func (b *fakeBackend) EnqueueUpdate(phase cluster.ShardState, request []byte, shardKey cluster.ShardKey, hasShardKey bool, EnqueueTimeout time.Duration) UpdateWaiter {
	b.enqueuedCounter.Add(1)
	b.enqueueMu.Lock()
	b.enqueuedPhases = append(b.enqueuedPhases, phase)
	b.enqueueMu.Unlock()
	if b.enqueueFn != nil {
		return b.enqueueFn()
	}
	return immediateWaiter{resp: append([]byte("ok:"), request...)}
}

func (b *fakeBackend) LeadershipTransfer() error {
	b.transfers.Add(1)
	if b.transferErr != nil {
		return b.transferErr
	}
	if !b.transferKeepsLeadership.Load() {
		b.loseLeadership()
	}
	return nil
}

func (b *fakeBackend) ReadLocal(fn func(log *slog.Logger) error) error {
	if b.readFn != nil {
		return b.readFn(fn)
	}
	return fn(slog.Default())
}

func (b *fakeBackend) enqueued() int { return int(b.enqueuedCounter.Load()) }

type immediateWaiter struct {
	resp []byte
	err  error
}

func (w immediateWaiter) Wait() ([]byte, uint64, error) { return w.resp, 1, w.err }

// blockedWaiter resolves only when release is closed.
type blockedWaiter struct{ release chan struct{} }

func (w blockedWaiter) Wait() ([]byte, uint64, error) {
	<-w.release
	return nil, 1, nil
}

// testWorker adapts a function to Worker.
type testWorker func(ctx context.Context) error

func (w testWorker) Run(ctx context.Context) error { return w(ctx) }

// testRuntime is a worker runtime with timings short enough for unit tests.
type testRuntime struct {
	*Runtime
	ready atomic.Bool
}

func newTestRuntime() *testRuntime {
	rt := &testRuntime{}
	rt.Runtime = &Runtime{
		Config: Config{
			PollInterval:   5 * time.Millisecond,
			StopTimeout:    150 * time.Millisecond,
			StallTimeout:   -1,
			BarrierTimeout: 200 * time.Millisecond,
			EnqueueTimeout: 50 * time.Millisecond,
			MaxInflight:    4,
			MaxLeaked:      2,
			BackoffMin:     5 * time.Millisecond,
			BackoffMax:     20 * time.Millisecond,
			Clock:          RealClock{},
		},
		IsReady:    rt.ready.Load,
		IsDisabled: func(string, string) bool { return false },
		Logger:     slog.New(slog.DiscardHandler),
	}
	rt.ready.Store(true)
	return rt
}

// startedWorker is what a test factory hands back to the test for each
// instance it builds.
type startedWorker struct {
	host Host
	// ctx is the context passed to Run.
	ctx context.Context
}

// newTestSet builds and starts a leader worker set with one worker named "w"
// whose Run is run, reporting each started instance on the returned channel.
func newTestSet(t *testing.T, be *fakeBackend, rt *testRuntime, run func(ctx context.Context, host Host) error) (*Set, <-chan startedWorker) {
	t.Helper()
	return newTestSetPlaced(t, be, rt, PlacementLeader, run)
}

// newTestSetPlaced is newTestSet for a worker with the given placement.
func newTestSetPlaced(t *testing.T, be *fakeBackend, rt *testRuntime, placement Placement, run func(ctx context.Context, host Host) error) (*Set, <-chan startedWorker) {
	t.Helper()
	started := make(chan startedWorker, 64)
	spec := Spec{
		Name:      "w",
		Placement: placement,
		New: func(host Host) Worker {
			return testWorker(func(ctx context.Context) error {
				started <- startedWorker{host: host, ctx: ctx}
				return run(ctx, host)
			})
		},
	}
	shard := &cluster.Shard{Id: "s1", LowerBound: 0, UpperBound: 100, State: cluster.ShardState_SHARD_STATE_ACTIVE}
	ws := NewSet(be, "Core", shard, []Spec{spec}, rt.Runtime)
	ws.Start()
	t.Cleanup(func() {
		ws.Shutdown(StopNodeStopping)
		ws.wait(2 * time.Second)
	})
	return ws, started
}

// blockUntilCancelled is a well-behaved worker body.
func blockUntilCancelled(ctx context.Context, _ Host) error {
	<-ctx.Done()
	return nil
}

func waitStarted(t *testing.T, started <-chan startedWorker) startedWorker {
	t.Helper()
	select {
	case w := <-started:
		return w
	case <-time.After(5 * time.Second):
		t.Fatal("worker never started")
		return startedWorker{}
	}
}

func requireNotStarted(t *testing.T, started <-chan startedWorker, within time.Duration) {
	t.Helper()
	select {
	case <-started:
		t.Fatal("worker started but must not have")
	case <-time.After(within):
	}
}

func requireStopCause(t *testing.T, w startedWorker, want StopCause) {
	t.Helper()
	select {
	case <-w.ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatalf("worker context never cancelled, wanted cause %q", want)
	}
	require.Equal(t, want, context.Cause(w.ctx))
}
