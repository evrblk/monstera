package shardworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
	"github.com/evrblk/monstera/transport"
)

// workerNamePattern is what a worker name may look like.
var workerNamePattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// Ids identifies a replica in worker metrics and logs.
type Ids struct {
	Node, Application, Shard, Replica string
}

// UpdateWaiter is an update handed to Raft that can be waited on.
type UpdateWaiter interface {
	// Wait blocks until the update is committed and applied (or fails) and returns
	// the core's response bytes and the Raft log index it committed at. It is
	// called exactly once.
	Wait() (response []byte, index uint64, err error)
}

// Backend is the replica as the worker machinery sees it. The monstera package
// implements it over a replica; tests substitute a fake. Every method is called
// concurrently with replica reconfiguration, so they must be cheap and lock-free
// where the replica's own accessors are.
type Backend interface {
	Ids() Ids
	RaftState() raft.RaftState
	RaftTerm() uint64
	// LeaderSignal is the replica's one-slot leadership channel: a wake-up only.
	LeaderSignal() <-chan bool
	// Barrier appends a Raft barrier and waits (bounded by ctx) until everything
	// committed before it is applied.
	Barrier(ctx context.Context, enqueueTimeout time.Duration) error
	// CaughtUp reports whether a replica that does not lead has heard from a leader
	// and applied everything it knows to be committed. It may be expensive, so the
	// supervisor calls it only while a worker is waiting to start.
	CaughtUp() bool
	LoadPhase() cluster.ShardState
	Frozen() bool
	IsRemoved() bool
	// EnqueueUpdate hands an update to Raft, routed under phase, without waiting
	// for the commit.
	EnqueueUpdate(phase cluster.ShardState, request []byte, shardKey cluster.ShardKey, hasShardKey bool, enqueueTimeout time.Duration) UpdateWaiter
	// ReadLocal runs fn as a core read; see Host.ReadLocal.
	ReadLocal(fn func(log *slog.Logger) error) error
	// LeadershipTransfer asks Raft to move leadership to another replica and
	// waits for the outcome.
	LeadershipTransfer() error
}

// Config is the set of worker timings and limits of a node.
type Config struct {
	// PollInterval is how often a supervisor re-evaluates whether its worker
	// should run when nothing woke it up.
	PollInterval time.Duration
	// StopTimeout is how long a stopping worker may take to return before it is
	// abandoned.
	StopTimeout time.Duration
	// StallTimeout is how long a worker that reports progress may go without
	// reporting it. Non-positive disables stall detection.
	StallTimeout time.Duration
	// BarrierTimeout bounds the whole warm-up barrier wait.
	BarrierTimeout time.Duration
	// EnqueueTimeout bounds how long a worker proposal (and the barrier) may wait
	// for the Raft leader loop to accept it.
	EnqueueTimeout time.Duration
	// MaxInflight bounds the unresolved proposals of one worker instance.
	MaxInflight int
	// MaxLeaked bounds the abandoned instances of one worker on one replica.
	MaxLeaked int
	// BackoffMin and BackoffMax bound the restart backoff after a failure.
	BackoffMin, BackoffMax time.Duration
	// Clock is the time source; nil means the wall clock.
	Clock Clock
}

// Runtime is the node-level environment of all supervisors.
type Runtime struct {
	Config Config
	// IsReady reports whether the node serves; it must be lock-free, because
	// supervisors call it while the node is stopping.
	IsReady func() bool
	// IsDisabled reports whether the node was configured not to run the worker
	// of the given core; nil means nothing is disabled.
	IsDisabled func(core, worker string) bool
	// Logger receives worker and supervisor diagnostics; nil means slog.Default().
	Logger *slog.Logger
}

// NewRuntime completes a Runtime: it defaults the clock, the logger and the
// disabled check.
func NewRuntime(cfg Config, isReady func() bool, disabled []string, logger *slog.Logger) *Runtime {
	if cfg.Clock == nil {
		cfg.Clock = RealClock{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Runtime{Config: cfg, IsReady: isReady, IsDisabled: DisabledMatcher(disabled), Logger: logger}
}

// DisabledMatcher turns a list of disabled workers into a predicate. An entry is
// "core/worker", "core/*" for every worker of a core, or "*" for all.
func DisabledMatcher(patterns []string) func(core, worker string) bool {
	set := make(map[string]struct{}, len(patterns))
	for _, p := range patterns {
		set[p] = struct{}{}
	}
	return func(core, worker string) bool {
		if len(set) == 0 {
			return false
		}
		for _, key := range []string{"*", core + "/*", core + "/" + worker} {
			if _, ok := set[key]; ok {
				return true
			}
		}
		return false
	}
}

// Set is the group of supervisors of one replica, one per registered
// worker. All its methods are safe on a nil receiver, which stands for a replica
// whose core has no workers.
type Set struct {
	be    Backend
	ids   Ids
	shard *cluster.Shard
	rt    *Runtime
	sups  []*workerSupervisor

	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
	once   sync.Once

	// exited is closed once every supervisor has returned.
	exited chan struct{}
}

// ValidateSpecs checks a core's worker registrations: names must be valid
// and unique across placements, every worker needs a factory and a known
// placement. A replica validates before it
// builds anything, so a bad registration fails the config apply instead of
// leaving a half-built replica behind.
func ValidateSpecs(specs []Spec) error {
	seen := make(map[string]struct{}, len(specs))
	for _, spec := range specs {
		if !workerNamePattern.MatchString(spec.Name) {
			return fmt.Errorf("monstera: invalid shard worker name %q (letters, digits, '_' and '-' only)", spec.Name)
		}
		if _, dup := seen[spec.Name]; dup {
			return fmt.Errorf("monstera: duplicate shard worker name %q", spec.Name)
		}
		if spec.New == nil {
			return fmt.Errorf("monstera: shard worker %q has no factory", spec.Name)
		}
		if spec.Placement != PlacementLeader && spec.Placement != PlacementEveryReplica {
			return fmt.Errorf("monstera: shard worker %q has an unknown placement %d", spec.Name, int(spec.Placement))
		}
		seen[spec.Name] = struct{}{}
	}
	return nil
}

// NewSet builds the supervisors for specs, which must have passed
// ValidateSpecs; it panics otherwise.
func NewSet(be Backend, coreName string, shard *cluster.Shard, specs []Spec, rt *Runtime) *Set {
	ids := be.Ids()
	ctx, cancel := context.WithCancelCause(context.Background())
	ws := &Set{
		be:     be,
		ids:    ids,
		rt:     rt,
		ctx:    ctx,
		cancel: cancel,
		exited: make(chan struct{}),
		shard: &cluster.Shard{
			Id:         shard.Id,
			LowerBound: shard.LowerBound,
			UpperBound: shard.UpperBound,
			ParentId:   shard.ParentId,
			State:      cluster.ShardState_SHARD_STATE_ACTIVE,
		},
	}

	if err := ValidateSpecs(specs); err != nil {
		panic(err)
	}
	for _, spec := range specs {
		ws.sups = append(ws.sups, &workerSupervisor{
			ws:       ws,
			spec:     spec,
			coreName: coreName,
			be:       be,
			rt:       rt,
			cfg:      &rt.Config,
			labels:   []string{ids.Node, ids.Application, ids.Shard, ids.Replica, spec.Name, spec.Placement.String()},
			wake:     make(chan struct{}, 1),
			logger: rt.Logger.With(
				"application", ids.Application, "shard", ids.Shard, "replica", ids.Replica, "worker", spec.Name),
		})
	}
	return ws
}

// start launches the supervisors and the leadership watcher.
func (ws *Set) Start() {
	if ws == nil {
		return
	}
	ws.once.Do(func() {
		for _, s := range ws.sups {
			ws.wg.Add(1)
			go s.loop()
		}
		ws.wg.Add(1)
		go ws.watchLeadership()
		go func() {
			ws.wg.Wait()
			close(ws.exited)
		}()
	})
}

// watchLeadership turns the replica's one-slot leadership signal, which a
// single receiver may consume, into a wake-up of every supervisor. The signal is
// only a hint: supervisors re-read the Raft state and term themselves.
func (ws *Set) watchLeadership() {
	defer ws.wg.Done()
	signal := ws.be.LeaderSignal()
	for {
		select {
		case <-ws.ctx.Done():
			return
		case <-signal:
			ws.Poke()
		}
	}
}

// poke wakes every supervisor to re-evaluate immediately. It never blocks.
func (ws *Set) Poke() {
	if ws == nil {
		return
	}
	for _, s := range ws.sups {
		s.poke()
	}
}

// shutdown cancels all workers of the replica with the given cause and returns
// at once; supervisors stop their instances on their own goroutines. The first
// cause wins. It never waits for worker code.
func (ws *Set) Shutdown(cause StopCause) {
	if ws == nil {
		return
	}
	ws.cancel(cause)
}

// Exited is closed once every supervisor of the set has returned.
func (ws *Set) Exited() <-chan struct{} {
	return ws.exited
}

// PokeAll wakes the supervisors of every set to re-evaluate now instead of at
// the next poll. It never blocks.
func PokeAll(sets []*Set) {
	for _, ws := range sets {
		ws.Poke()
	}
}

// StopAll cancels every set with cause and waits for all their supervisors to
// exit against one shared deadline, so N stuck workers cost one timeout, not N.
// A supervisor first closes its instance's gate, which waits at most
// EnqueueTimeout, and then waits at most StopTimeout for the worker, so the
// deadline allows for both. It reports whether everything exited in time.
func StopAll(rt *Runtime, sets []*Set, cause StopCause) bool {
	for _, ws := range sets {
		ws.Shutdown(cause)
	}

	cfg := rt.Config
	deadline := cfg.Clock.NewTimer(cfg.StopTimeout + cfg.EnqueueTimeout + cfg.PollInterval)
	defer deadline.Stop()
	for _, ws := range sets {
		select {
		case <-ws.exited:
		case <-deadline.C():
			return false
		}
	}
	return true
}

// wait blocks until every supervisor has exited or the timeout passes, and
// reports whether they all exited.
func (ws *Set) wait(timeout time.Duration) bool {
	if ws == nil {
		return true
	}
	timer := ws.rt.Config.Clock.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ws.exited:
		return true
	case <-timer.C():
		return false
	}
}

// states reports the observed state of every worker for ListReplicaStates.
func (ws *Set) States() []transport.WorkerState {
	if ws == nil {
		return nil
	}
	out := make([]transport.WorkerState, 0, len(ws.sups))
	for _, s := range ws.sups {
		out = append(out, s.state())
	}
	return out
}

// workerStatus is what a supervisor reports about its worker.
type workerStatus struct {
	running             bool
	since               time.Time
	restarts            int
	consecutiveFailures int
	lastError           string
}

// workerSupervisor owns one worker of one replica. It is level-triggered: on
// every wake-up it recomputes whether the worker should run and converges to
// that, so a missed signal costs one poll interval, never correctness.
type workerSupervisor struct {
	ws       *Set
	spec     Spec
	coreName string
	be       Backend
	rt       *Runtime
	cfg      *Config
	labels   []string
	logger   *slog.Logger

	wake chan struct{}

	mu     sync.Mutex
	status workerStatus
	// leaked counts abandoned instances that have not returned yet.
	leaked int
	// current is the instance that owns the worker's published state; a stopped
	// or abandoned instance that is still running must not touch it.
	current *workerInstance
	// metricsClosed is set when the supervisor exits and deletes its gauges, so a
	// late write from an abandoned instance cannot bring a series back.
	metricsClosed bool
	// blocked is set while the worker is wanted here but held back by abandoned
	// instances.
	blocked bool

	// lastHandoff is when this supervisor last asked for leadership to move away;
	// only the supervisor goroutine reads it. handoffBusy is set while a transfer
	// is in flight.
	lastHandoff time.Time
	handoffBusy atomic.Bool
}

// adjustLeaked changes the count of abandoned instances still alive and
// publishes it, returning the new count. Publishing happens under the lock so two
// instances returning at once cannot leave the gauge at a stale value.
func (s *workerSupervisor) adjustLeaked(delta int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leaked += delta
	if !s.metricsClosed {
		workerLeaked.WithLabelValues(s.labels...).Set(float64(s.leaked))
	}
	return s.leaked
}

// setGauge sets one of the supervisor's gauges unless the supervisor has
// already exited and deleted them.
func (s *workerSupervisor) setGauge(g *prometheus.GaugeVec, v float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metricsClosed {
		return
	}
	g.WithLabelValues(s.labels...).Set(v)
}

// closeMetrics deletes the supervisor's gauge series for good.
func (s *workerSupervisor) closeMetrics() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.metricsClosed = true
	workerRunning.DeleteLabelValues(s.labels...)
	workerLastSuccess.DeleteLabelValues(s.labels...)
	workerLastProgress.DeleteLabelValues(s.labels...)
	workerLeaked.DeleteLabelValues(s.labels...)
}

func (s *workerSupervisor) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *workerSupervisor) now() time.Time { return s.cfg.Clock.Now() }

// state returns the observable state of the worker.
func (s *workerSupervisor) state() transport.WorkerState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return transport.WorkerState{
		Name:                s.spec.Name,
		Running:             s.status.running,
		Disabled:            s.rt.IsDisabled(s.coreName, s.spec.Name),
		Since:               s.status.since,
		Restarts:            s.status.restarts,
		ConsecutiveFailures: s.status.consecutiveFailures,
		LastError:           s.status.lastError,
		Blocked:             s.blocked,
		LeakedInstances:     s.leaked,
		Placement:           s.spec.Placement.String(),
	}
}

func (s *workerSupervisor) setBlocked(blocked bool) {
	s.mu.Lock()
	s.blocked = blocked
	s.mu.Unlock()
}

func (s *workerSupervisor) setRunning(running bool) {
	v := 0.0
	if running {
		v = 1
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.status.running = running
	s.status.since = s.now()
	if !s.metricsClosed {
		workerRunning.WithLabelValues(s.labels...).Set(v)
	}
}

func (s *workerSupervisor) recordError(err error) {
	s.mu.Lock()
	s.status.lastError = err.Error()
	s.mu.Unlock()
}

// recordTick tracks the results of an instance's ticks for the
// consecutive-failure counter and the ticks metric. Ticks of an instance that is
// no longer the current one (a stopped worker that ignored cancellation) are
// dropped, so they cannot overwrite the live worker's state.
func (s *workerSupervisor) recordTick(inst *workerInstance, result string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metricsClosed || s.current != inst {
		return
	}

	workerTicksTotal.WithLabelValues(append(append([]string{}, s.labels...), result)...).Inc()
	if result == "ok" {
		s.status.consecutiveFailures = 0
		workerLastSuccess.WithLabelValues(s.labels...).Set(float64(s.now().Unix()))
		return
	}
	s.status.consecutiveFailures++
	if err != nil {
		s.status.lastError = err.Error()
	}
}

// publishProgress exports an instance's progress, unless it is no longer the
// current one.
func (s *workerSupervisor) publishProgress(inst *workerInstance, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metricsClosed || s.current != inst {
		return
	}
	workerLastProgress.WithLabelValues(s.labels...).Set(float64(at.Unix()))
}

// wantCause reports why the worker must not run right now, or "" if it should.
// When running is true, startTerm is the term the running instance started in
// (it is unused for a worker that runs on every replica, which does not follow
// leadership). The checks are ordered from the most to the least specific reason.
func (s *workerSupervisor) wantCause(running bool, startTerm uint64) StopCause {
	if ctx := s.ws.ctx; ctx.Err() != nil {
		if cause, ok := context.Cause(ctx).(StopCause); ok {
			return cause
		}
		return StopNodeStopping
	}
	if !s.rt.IsReady() {
		return StopNodeStopping
	}
	if s.be.IsRemoved() {
		return StopReplicaRemoved
	}
	if s.rt.IsDisabled(s.coreName, s.spec.Name) {
		return stopDisabled
	}
	if s.be.LoadPhase() != cluster.ShardState_SHARD_STATE_ACTIVE || s.be.Frozen() {
		return StopShardInactive
	}
	if s.spec.Placement == PlacementEveryReplica {
		// A worker on every replica runs through leadership changes: only a replica
		// whose Raft stopped (a fatal core error) has no use for it.
		if s.be.RaftState() == raft.Shutdown {
			return StopReplicaFailed
		}
		return ""
	}
	// State is read before the term: a leader that is re-elected in between
	// shows a later term, never an older one.
	state := s.be.RaftState()
	term := s.be.RaftTerm()
	if state != raft.Leader {
		return StopLeadershipLost
	}
	if running && term != startTerm {
		return StopTermChanged
	}
	return ""
}

// sleep waits for d or for shutdown, returning false on shutdown. A wake-up
// does not end it early.
func (s *workerSupervisor) sleep(d time.Duration) bool {
	timer := s.cfg.Clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-s.ws.ctx.Done():
		return false
	case <-timer.C():
		return true
	}
}

// idleWait waits for a wake-up, a poll tick or shutdown, returning false on
// shutdown.
func (s *workerSupervisor) idleWait() bool {
	timer := s.cfg.Clock.NewTimer(s.cfg.PollInterval)
	defer timer.Stop()
	select {
	case <-s.ws.ctx.Done():
		return false
	case <-s.wake:
		return true
	case <-timer.C():
		return true
	}
}

// restartBackoff is the exponential restart delay after worker failures.
type restartBackoff struct {
	min, max, cur time.Duration
}

// next returns the delay before the next restart. A worker that stayed up for
// at least twice the maximum delay starts over at the minimum.
func (b *restartBackoff) next(ranFor time.Duration) time.Duration {
	switch {
	case b.cur == 0 || ranFor >= 2*b.max:
		b.cur = b.min
	default:
		b.cur = min(2*b.cur, b.max)
	}
	return b.cur
}

// loop is the supervisor goroutine: Idle, Warming (barrier), Running, Stopping.
func (s *workerSupervisor) loop() {
	defer s.ws.wg.Done()
	defer s.closeMetrics()

	s.setGauge(workerRunning, 0)
	s.setGauge(workerLeaked, 0)

	backoff := restartBackoff{min: s.cfg.BackoffMin, max: s.cfg.BackoffMax}
	for {
		if !s.awaitStartable() {
			return
		}

		wantSince := s.now()
		inst, err := s.start(wantSince)
		if err != nil {
			s.logger.Warn("shard worker failed to start", "error", err)
			s.recordError(err)

			// A failed warm-up is retried at the poll rate; a factory that panics or
			// returns nothing is the worker's own failure and backs off like one.
			delay := s.cfg.PollInterval
			var fe *factoryError
			if errors.As(err, &fe) {
				s.countExit(fe.reason)
				s.mu.Lock()
				s.status.restarts++
				s.mu.Unlock()
				delay = backoff.next(0)
			}
			if !s.sleep(delay) {
				return
			}
			continue
		}
		if inst == nil {
			// Leadership or config moved during warm-up; re-evaluate.
			if s.ws.ctx.Err() != nil {
				return
			}
			continue
		}

		startedAt := s.now()
		cause := s.supervise(inst)
		reason := s.stopInstance(inst, cause)
		ranFor := s.now().Sub(startedAt)

		if inst.fatal.Load() {
			s.logger.Error("shard worker stopped: replica shut down after a fatal core error")
			s.countExit(string(StopReplicaFailed))
			return
		}
		s.countExit(reason)

		if workerCausedExit(reason) {
			s.mu.Lock()
			s.status.restarts++
			s.mu.Unlock()
			if !s.sleep(backoff.next(ranFor)) {
				return
			}
		}
	}
}

// workerCausedExit reports whether an exit reason is the worker's own doing
// (as opposed to the framework stopping it), which earns a restart backoff.
func workerCausedExit(reason string) bool {
	switch reason {
	case "error", "panic", "returned", string(StopStalled):
		return true
	}
	return false
}

func (s *workerSupervisor) countExit(reason string) {
	workerExitsTotal.WithLabelValues(append(append([]string{}, s.labels...), reason)...).Inc()
}

// awaitStartable blocks until the worker should run and may (the leak cap is not
// reached), returning false on shutdown. At the cap the worker is blocked. For a
// leader worker this replica leads but cannot run it, so nothing would run it
// anywhere, and it hands leadership to another replica instead. A worker on every
// replica is only missing from this replica, and moving leadership would not
// bring it back, so it is just reported as blocked.
func (s *workerSupervisor) awaitStartable() bool {
	capWarned := false
	for {
		if s.ws.ctx.Err() != nil {
			s.setBlocked(false)
			return false
		}
		if s.wantCause(false, 0) == "" {
			s.mu.Lock()
			leaked := s.leaked
			s.mu.Unlock()
			if leaked < s.cfg.MaxLeaked {
				s.setBlocked(false)
				return true
			}
			s.setBlocked(true)
			if !capWarned {
				capWarned = true
				s.logger.Error("shard worker is wanted but not started: too many abandoned instances are still running", "leaked", leaked)
			}
			if s.spec.Placement == PlacementLeader {
				s.handOffLeadership(leaked)
			}
		} else {
			s.setBlocked(false)
			capWarned = false
		}
		if !s.idleWait() {
			s.setBlocked(false)
			return false
		}
	}
}

// handOffLeadership asks Raft to move leadership to another replica, whose worker
// has no abandoned instances, so a blocked worker does not silence the shard for
// as long as this replica leads. It runs the transfer in the background (it waits
// for the other replica to take over) and at most once per ten stop timeouts: a
// worker that hangs everywhere, for instance on a dependency that is down, is
// not cured by moving, and each replica needs a whole series of stuck instances
// to reach the cap, so leadership does not ping-pong.
func (s *workerSupervisor) handOffLeadership(leaked int) {
	cooldown := 10 * s.cfg.StopTimeout
	now := s.now()
	if !s.lastHandoff.IsZero() && now.Sub(s.lastHandoff) < cooldown {
		return
	}
	if !s.handoffBusy.CompareAndSwap(false, true) {
		return
	}
	s.lastHandoff = now

	s.logger.Error("handing leadership to another replica: the worker is blocked here", "leaked", leaked)
	go func() {
		defer s.handoffBusy.Store(false)
		result := "ok"
		if err := s.be.LeadershipTransfer(); err != nil {
			result = "error"
			s.logger.Warn("leadership hand-off failed", "error", err)
		}
		workerHandoffsTotal.WithLabelValues(append(append([]string{}, s.labels...), result)...).Inc()
	}()
}

// start warms the replica up and starts a worker instance. It returns (nil, nil)
// when leadership, the config or shutdown moved while warming up, and an error
// when the barrier or the factory failed.
func (s *workerSupervisor) start(wantSince time.Time) (*workerInstance, error) {
	term0, ok, err := s.warmUp()
	if err != nil || !ok {
		return nil, err
	}
	if s.wantCause(false, 0) != "" {
		return nil, nil
	}

	inst := newWorkerInstance(s, term0)
	w, err := s.build(inst)
	if err != nil {
		// The factory had the instance's host: close its gate in case it handed the
		// host to a goroutine before failing, and release its context.
		inst.cancel(nil)
		inst.halt()
		return nil, err
	}

	workerStartDuration.WithLabelValues(s.labels...).Observe(s.now().Sub(wantSince).Seconds())
	if s.spec.Placement == PlacementLeader {
		s.logger.Info("shard worker started", "term", term0)
	} else {
		s.logger.Info("shard worker started")
	}
	s.mu.Lock()
	s.current = inst
	s.mu.Unlock()
	s.setRunning(true)
	go s.runInstance(inst, w)
	return inst, nil
}

// warmUp prepares the replica for a new instance and returns the term the
// instance is pinned to (always 0 for a worker on every replica, which is not
// tied to a term). ok is false when leadership, the config or shutdown moved while
// warming up and the supervisor must re-evaluate.
func (s *workerSupervisor) warmUp() (term uint64, ok bool, err error) {
	if s.spec.Placement == PlacementEveryReplica {
		return s.warmUpReplica()
	}
	return s.warmUpLeader()
}

// warmUpLeader appends a Raft barrier, which guarantees every entry committed
// before this leader's term is applied, so the worker's first local read is not
// older than the log. hraft's timeout bounds only enqueueing, so the wait is
// bounded here.
func (s *workerSupervisor) warmUpLeader() (uint64, bool, error) {
	if s.be.RaftState() != raft.Leader {
		return 0, false, nil
	}
	term0 := s.be.RaftTerm()

	bctx, cancel := context.WithTimeout(s.ws.ctx, s.cfg.BarrierTimeout)
	err := s.be.Barrier(bctx, s.cfg.EnqueueTimeout)
	cancel()
	if err != nil {
		if s.ws.ctx.Err() != nil || errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("warm-up barrier: %w", err)
	}

	// The barrier was appended in some term between the two reads; equal terms
	// mean one uninterrupted leadership.
	state := s.be.RaftState()
	term1 := s.be.RaftTerm()
	if state != raft.Leader || term1 != term0 {
		return 0, false, nil
	}
	return term0, true, nil
}

// warmUpReplica readies a replica for a worker that runs on every replica. A
// replica that leads pays the barrier. One that does not waits, at the poll rate,
// until it has heard from a leader and applied everything it knows to be
// committed, so the worker's first local read is not from an empty or half
// restored state. It is not repeated later: the worker treats its local view as a
// hint, as any follower read does.
func (s *workerSupervisor) warmUpReplica() (uint64, bool, error) {
	if s.be.RaftState() == raft.Leader {
		_, ok, err := s.warmUpLeader()
		return 0, ok, err
	}
	for !s.be.CaughtUp() {
		// Leadership gained while waiting means the barrier path now applies.
		if s.wantCause(false, 0) != "" || s.be.RaftState() == raft.Leader {
			return 0, false, nil
		}
		if !s.idleWait() {
			return 0, false, nil
		}
	}
	return 0, true, nil
}

// factoryError is a failure of the worker factory itself. reason is the exit
// metric label it is counted under.
type factoryError struct {
	reason string
	err    error
}

func (e *factoryError) Error() string { return e.err.Error() }
func (e *factoryError) Unwrap() error { return e.err }

// build calls the worker factory, containing a panic in it.
func (s *workerSupervisor) build(inst *workerInstance) (w Worker, err error) {
	defer func() {
		if p := recover(); p != nil {
			s.logger.Error("shard worker factory panicked", "panic", p, "stack", string(debug.Stack()))
			w = nil
			err = &factoryError{reason: "panic", err: fmt.Errorf("worker factory panicked: %v", p)}
		}
	}()
	w = s.spec.New(inst.host)
	if w == nil {
		return nil, &factoryError{reason: "error", err: errors.New("worker factory returned nil")}
	}
	return w, nil
}

// workerExit is how a worker's Run ended.
type workerExit struct {
	err      error
	panicked bool
}

// runInstance runs the worker and records how it ended. It is the instance's
// goroutine; it cannot be killed, only waited for.
func (s *workerSupervisor) runInstance(inst *workerInstance, w Worker) {
	defer func() {
		inst.mu.Lock()
		inst.exited = true
		abandoned := inst.abandoned
		inst.mu.Unlock()

		if abandoned {
			leaked := s.adjustLeaked(-1)
			s.logger.Warn("abandoned shard worker finally returned", "leaked", leaked)
		}
		close(inst.done)
	}()
	defer func() {
		if p := recover(); p != nil {
			s.logger.Error("shard worker panicked", "panic", p, "stack", string(debug.Stack()))
			inst.exit = workerExit{err: fmt.Errorf("worker panicked: %v", p), panicked: true}
		}
	}()

	err := w.Run(inst.runCtx)
	inst.exit = workerExit{err: err}
}

// supervise watches a running instance and returns the cause to stop it with, or
// "" if it exited by itself while nothing asked it to stop.
func (s *workerSupervisor) supervise(inst *workerInstance) StopCause {
	for {
		timer := s.cfg.Clock.NewTimer(s.cfg.PollInterval)
		select {
		case <-inst.done:
			timer.Stop()
			// A worker that ends by itself while a stop condition holds (it saw
			// ErrNotLeader or ErrWorkerHalted from a proposal and returned, or the
			// node began stopping) is reacting to that condition, not failing: it
			// gets no restart backoff, and its exit is attributed to the condition.
			return s.wantCause(true, inst.startTerm)
		case <-s.wake:
		case <-timer.C():
		case <-s.ws.ctx.Done():
		}
		timer.Stop()

		if cause := s.wantCause(true, inst.startTerm); cause != "" {
			return cause
		}
		if inst.stalled() {
			s.logger.Error("shard worker made no progress", "stall_timeout", s.cfg.StallTimeout)
			return StopStalled
		}
	}
}

// stopInstance cancels the instance, closes its gate and waits up to
// stopTimeout for Run to return. A worker that does not return is abandoned: its
// goroutine lives on, but its gate is closed, so it can no longer write to the
// shard. It returns the exit reason for metrics.
func (s *workerSupervisor) stopInstance(inst *workerInstance, cause StopCause) string {
	defer func() {
		// Release the instance's context (a worker that returned by itself was never
		// cancelled) and make it a bystander: whatever an abandoned instance still
		// reports must not touch the worker's published state.
		inst.cancel(nil)
		s.mu.Lock()
		if s.current == inst {
			s.current = nil
		}
		s.mu.Unlock()
	}()

	if cause != "" {
		inst.cancel(cause)
		s.logger.Info("stopping shard worker", "cause", string(cause))
	}
	// Close the gate: after this returns the instance can never start another
	// hraft.Apply. It waits only for proposals that are mid-enqueue, which are
	// bounded by enqueueTimeout.
	inst.halt()

	timer := s.cfg.Clock.NewTimer(s.cfg.StopTimeout)
	defer timer.Stop()
	select {
	case <-inst.done:
	case <-timer.C():
		inst.mu.Lock()
		if !inst.exited {
			inst.abandoned = true
			inst.mu.Unlock()

			leaked := s.adjustLeaked(1)
			workerStopTimeoutsTotal.WithLabelValues(s.labels...).Inc()
			s.logger.Error("shard worker ignored cancellation and was abandoned", "cause", string(cause), "timeout", s.cfg.StopTimeout, "leaked", leaked)
		} else {
			inst.mu.Unlock()
		}
	}

	s.setRunning(false)

	if cause != "" {
		return string(cause)
	}
	// The worker ended by itself.
	exit := inst.exit
	switch {
	case exit.panicked:
		s.recordError(exit.err)
		return "panic"
	case exit.err != nil:
		s.recordError(exit.err)
		s.logger.Warn("shard worker returned an error", "error", exit.err)
		return "error"
	default:
		s.logger.Warn("shard worker returned before being stopped")
		return "returned"
	}
}

// workerInstance is one run of a worker: from a successful start to the return
// of its Run.
type workerInstance struct {
	sup       *workerSupervisor
	startTerm uint64

	// ctx is cancelled (with a StopCause) to ask the worker to stop; runCtx is the
	// context Run receives, carrying the run info.
	ctx    context.Context
	cancel context.CancelCauseFunc
	runCtx context.Context
	host   *workerHost

	// gate serializes halting against proposals: proposers hold it shared across
	// the check and the enqueue of one proposal; halt takes it exclusively to set
	// closed. halted mirrors closed for lock-free readers.
	gate   sync.RWMutex
	closed bool
	halted atomic.Bool

	// slots bounds the proposals of this instance that have not resolved yet.
	slots chan struct{}

	done chan struct{}
	exit workerExit // written before done is closed

	mu        sync.Mutex
	exited    bool
	abandoned bool

	// lastProgress is the unix nanoseconds of the last progress report, 0 if the
	// worker has never reported any (and so is not stall-checked). idle is set
	// while the worker waits for its next tick; an idle worker is not stalled.
	lastProgress atomic.Int64
	idle         atomic.Bool
	// fatal is set when a core read failed fatally for this worker.
	fatal atomic.Bool
}

func newWorkerInstance(s *workerSupervisor, startTerm uint64) *workerInstance {
	inst := &workerInstance{
		sup:       s,
		startTerm: startTerm,
		slots:     make(chan struct{}, s.cfg.MaxInflight),
		done:      make(chan struct{}),
	}
	inst.ctx, inst.cancel = context.WithCancelCause(s.ws.ctx)
	inst.runCtx = context.WithValue(inst.ctx, workerRunInfoKey{}, &workerRunInfo{
		progress: inst.markProgress,
		idle:     inst.idle.Store,
		tick:     func(result string, err error) { s.recordTick(inst, result, err) },
		logger:   s.logger,
		clock:    s.cfg.Clock,
	})
	inst.host = &workerHost{inst: inst, shard: s.ws.shard, logger: s.logger}
	return inst
}

// halt closes the gate. It cancels nothing; callers cancel the context first so
// that waiting proposers return.
func (i *workerInstance) halt() {
	i.gate.Lock()
	i.closed = true
	i.halted.Store(true)
	i.gate.Unlock()
}

func (i *workerInstance) markProgress() {
	now := i.sup.now()
	i.lastProgress.Store(now.UnixNano())
	i.sup.publishProgress(i, now)
}

// stalled reports whether a worker that reports progress has stopped doing so.
func (i *workerInstance) stalled() bool {
	timeout := i.sup.cfg.StallTimeout
	if timeout <= 0 || i.idle.Load() {
		return false
	}
	last := i.lastProgress.Load()
	if last == 0 {
		return false
	}
	return i.sup.now().Sub(time.Unix(0, last)) > timeout
}

// workerHost is the Host of one instance.
type workerHost struct {
	inst   *workerInstance
	shard  *cluster.Shard
	logger *slog.Logger
}

var _ Host = (*workerHost)(nil)

func (h *workerHost) Shard() *cluster.Shard {
	return proto.Clone(h.shard).(*cluster.Shard)
}

func (h *workerHost) ReplicaId() string { return h.inst.sup.ws.ids.Replica }

func (h *workerHost) Logger() *slog.Logger { return h.logger }

func (h *workerHost) Progress() { h.inst.markProgress() }

func (h *workerHost) ReadLocal(fn func(log *slog.Logger) error) error {
	inst := h.inst
	be := inst.sup.be
	if inst.halted.Load() || be.IsRemoved() {
		return ErrWorkerHalted
	}
	err := be.ReadLocal(fn)
	if errors.Is(err, ErrReplicaFatal) {
		inst.fatal.Store(true)
	}
	return err
}

// Propose is the only way a worker reaches Raft. Every proposal passes the gate:
// the instance, the replica and the shard are re-checked for each one, so
// stopping, removal, a phase change or a change of leadership take
// effect on the very next proposal even while the worker is still running.
func (h *workerHost) Propose(ctx context.Context, rpcRequest []byte, key cluster.ShardKey, hasKey bool) ([]byte, error) {
	inst := h.inst
	s := inst.sup

	// A worker on every replica only observes: it has no term to fence its writes
	// with, and the same call would otherwise succeed on the leader and fail
	// elsewhere.
	if s.spec.Placement == PlacementEveryReplica {
		return nil, ErrWorkerReadOnly
	}

	// A cancelled caller never starts a proposal, even with a slot free.
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// A slot is taken before any lock, so a proposer waiting for one can never
	// hold off a halt.
	select {
	case inst.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-inst.ctx.Done():
		s.countProposal("halted")
		return nil, ErrWorkerHalted
	}

	waiter, err := h.enqueue(rpcRequest, key, hasKey)
	if err != nil {
		<-inst.slots
		s.countProposal(proposalResult(err))
		return nil, err
	}

	type outcome struct {
		resp []byte
		err  error
	}
	resultCh := make(chan outcome, 1)
	go func() {
		resp, _, err := waiter.Wait()
		<-inst.slots
		s.countProposal(proposalResult(err))
		resultCh <- outcome{resp: resp, err: err}
	}()

	finish := func(o outcome) ([]byte, error) {
		if o.err != nil {
			return nil, classifyProposalError(o.err)
		}
		return o.resp, nil
	}

	select {
	case o := <-resultCh:
		return finish(o)
	case <-ctx.Done():
		select {
		case o := <-resultCh:
			return finish(o)
		default:
		}
		return nil, ctx.Err()
	case <-inst.ctx.Done():
		select {
		case o := <-resultCh:
			return finish(o)
		default:
		}
		return nil, fmt.Errorf("%w: the outcome of an in-flight proposal is unknown", ErrWorkerHalted)
	}
}

// enqueue runs the gate and, if it passes, hands the update to Raft. The check
// and the enqueue share one read-side critical section of the instance's gate:
// halt takes the write side, so once halt returns this instance can never start
// another proposal. Only the enqueue happens under the lock, never the wait for
// the commit.
func (h *workerHost) enqueue(request []byte, key cluster.ShardKey, hasKey bool) (UpdateWaiter, error) {
	inst := h.inst
	s := inst.sup
	be := s.be

	// Lock-free fast path. A halt waiting for the write lock makes new readers
	// queue behind it, so without this a proposal made after a removal or a stop
	// would wait for a stuck enqueue to finish before being rejected.
	if inst.ctx.Err() != nil || be.IsRemoved() {
		return nil, ErrWorkerHalted
	}

	inst.gate.RLock()
	defer inst.gate.RUnlock()

	if inst.closed || inst.ctx.Err() != nil || be.IsRemoved() {
		return nil, ErrWorkerHalted
	}

	// One load: the check below and the routing stamp of the update use the same
	// value, so a worker command is never stamped for a split it was not
	// checked against.
	phase := be.LoadPhase()
	if phase != cluster.ShardState_SHARD_STATE_ACTIVE {
		return nil, ErrWorkerHalted
	}
	if be.Frozen() {
		return nil, fmt.Errorf("%w: %w", ErrWorkerHalted, ErrShardFrozen)
	}

	// State is read before the term, as in the supervisor.
	state := be.RaftState()
	term := be.RaftTerm()
	if state != raft.Leader || term != inst.startTerm {
		return nil, ErrNotLeader
	}

	return be.EnqueueUpdate(phase, request, key, hasKey, s.cfg.EnqueueTimeout), nil
}

// classifyProposalError maps errors from the Raft layer onto the worker-facing
// vocabulary, keeping the original error matchable.
func classifyProposalError(err error) error {
	switch {
	case errors.Is(err, ErrShardFrozen):
		return fmt.Errorf("%w: %w", ErrWorkerHalted, err)
	case errors.Is(err, raft.ErrShutdown):
		return fmt.Errorf("%w: %w", ErrWorkerHalted, err)
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost):
		return fmt.Errorf("%w: %w", ErrNotLeader, err)
	default:
		return err
	}
}

// proposalResult is the label value of the proposals metric for err.
func proposalResult(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrShardFrozen):
		return "frozen"
	case errors.Is(err, ErrWorkerHalted), errors.Is(err, raft.ErrShutdown):
		return "halted"
	case errors.Is(err, ErrNotLeader), errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost):
		return "not_leader"
	case errors.Is(err, raft.ErrEnqueueTimeout):
		return "enqueue_timeout"
	default:
		return "error"
	}
}

func (s *workerSupervisor) countProposal(result string) {
	workerProposalsTotal.WithLabelValues(append(append([]string{}, s.labels...), result)...).Inc()
}
