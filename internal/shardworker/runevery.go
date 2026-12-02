package shardworker

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"
)

// Timer is the subset of time.Timer the worker machinery needs.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// Clock is the time source of the supervisors and RunEvery, replaceable
// in tests.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// RealClock is the wall clock.
type RealClock struct{}

var _ Clock = RealClock{}

func (RealClock) Now() time.Time { return time.Now() }

func (RealClock) NewTimer(d time.Duration) Timer {
	return &stdTimer{t: time.NewTimer(d)}
}

type stdTimer struct{ t *time.Timer }

func (s *stdTimer) C() <-chan time.Time { return s.t.C }
func (s *stdTimer) Stop() bool          { return s.t.Stop() }

// workerRunInfo is what the supervisor attaches to a worker's run context so
// that RunEvery can report to it without a handle on the host.
type workerRunInfo struct {
	// progress records that the worker is making progress.
	progress func()
	// idle records that the worker is waiting for its next tick (true) or busy
	// with one (false). An idle worker is not stall-checked: only work can hang,
	// not waiting. May be nil.
	idle func(idle bool)
	// tick records the result of one RunEvery tick: "ok", "error" or "timeout".
	tick   func(result string, err error)
	logger *slog.Logger
	clock  Clock
}

type workerRunInfoKey struct{}

// markIdle reports idleness to the supervisor, if there is one.
func (i *workerRunInfo) markIdle(idle bool) {
	if i.idle != nil {
		i.idle(idle)
	}
}

func runInfoFrom(ctx context.Context) *workerRunInfo {
	if info, ok := ctx.Value(workerRunInfoKey{}).(*workerRunInfo); ok {
		return info
	}
	return &workerRunInfo{
		progress: func() {},
		tick:     func(string, error) {},
		logger:   slog.Default(),
		clock:    RealClock{},
	}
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
// shows. RunEvery marks progress at
// the start and the end of every tick, and is idle in between, so a tick that
// hangs is caught by stall detection (keep WorkerStallTimeout above the tick
// timeout), a tick that fails quickly is not, and a long interval is never
// mistaken for a stall.
func RunEvery(interval, tickTimeout time.Duration, fn func(ctx context.Context) error) Worker {
	if interval <= 0 {
		panic("monstera: RunEvery interval must be positive")
	}
	if tickTimeout <= 0 {
		panic("monstera: RunEvery tick timeout must be positive")
	}
	if fn == nil {
		panic("monstera: RunEvery needs a function")
	}
	return &runEveryWorker{interval: interval, tickTimeout: tickTimeout, fn: fn}
}

type runEveryWorker struct {
	interval    time.Duration
	tickTimeout time.Duration
	fn          func(ctx context.Context) error
}

func (w *runEveryWorker) Run(ctx context.Context) error {
	info := runInfoFrom(ctx)
	info.progress()

	delay := time.Duration(rand.Int64N(int64(w.interval)))
	for {
		// Waiting for the next tick is not a hang, however long the interval.
		info.markIdle(true)
		timer := info.clock.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C():
		}
		info.markIdle(false)
		info.progress()

		if err := w.tick(ctx, info); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
		delay = jittered(w.interval)
	}
}

// tick runs one tick. It returns an error only when the worker must end.
func (w *runEveryWorker) tick(ctx context.Context, info *workerRunInfo) (fatal error) {
	tctx, cancel := context.WithTimeout(ctx, w.tickTimeout)
	defer cancel()

	err := w.fn(tctx)
	switch {
	case err == nil:
		info.tick("ok", nil)
	case errors.Is(err, ErrWorkerReadOnly):
		info.logger.Error("worker proposed an update but runs on every replica, where it is read-only; stopping it", "error", err)
		info.tick("error", err)
		fatal = err
	case errors.Is(err, ErrWorkerHalted) || errors.Is(err, ErrNotLeader) || ctx.Err() != nil:
		// The worker is being stopped, or leadership just moved and the supervisor
		// has not cancelled it yet (the gate notices first); not a failure of the
		// tick, and not worth a warning, a failed-tick count or a last error on every
		// failover.
	case errors.Is(err, context.DeadlineExceeded) && tctx.Err() != nil:
		info.logger.Warn("worker tick timed out", "timeout", w.tickTimeout, "error", err)
		info.tick("timeout", err)
	default:
		info.logger.Warn("worker tick failed", "error", err)
		info.tick("error", err)
	}
	info.progress()
	return fatal
}

// jittered returns d with up to ±10 % random jitter.
func jittered(d time.Duration) time.Duration {
	span := int64(d) / 5 // total width of the ±10 % window
	if span <= 0 {
		return d
	}
	return d - time.Duration(span/2) + time.Duration(rand.Int64N(span))
}
