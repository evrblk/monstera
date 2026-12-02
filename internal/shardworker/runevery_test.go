package shardworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// manualClock is a Clock whose timers fire only when the test advances it.
type manualClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*manualTimer
	created chan time.Duration
}

type manualTimer struct {
	c       chan time.Time
	at      time.Time
	stopped bool
}

func (t *manualTimer) C() <-chan time.Time { return t.c }
func (t *manualTimer) Stop() bool {
	was := !t.stopped
	t.stopped = true
	return was
}

func newManualClock() *manualClock {
	return &manualClock{now: time.Unix(1_000_000, 0), created: make(chan time.Duration, 100)}
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &manualTimer{c: make(chan time.Time, 1), at: c.now.Add(d)}
	c.timers = append(c.timers, t)
	c.created <- d
	return t
}

// Advance moves time forward and fires every timer that became due.
func (c *manualClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	for _, t := range c.timers {
		if !t.stopped && !t.at.After(c.now) {
			t.stopped = true
			t.c <- c.now
		}
	}
}

func (c *manualClock) nextTimerDuration(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-c.created:
		return d
	case <-time.After(5 * time.Second):
		t.Fatal("no timer was created")
		return 0
	}
}

type tickRecord struct {
	result string
	err    error
}

// runEveryHarness runs w with a run info that records ticks and progress.
type runEveryHarness struct {
	clock    *manualClock
	ticks    chan tickRecord
	progress chan struct{}
	done     chan error
	cancel   context.CancelFunc
}

func startRunEvery(t *testing.T, w Worker) *runEveryHarness {
	t.Helper()
	h := &runEveryHarness{
		clock:    newManualClock(),
		ticks:    make(chan tickRecord, 100),
		progress: make(chan struct{}, 100),
		done:     make(chan error, 1),
	}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), workerRunInfoKey{}, &workerRunInfo{
		progress: func() { h.progress <- struct{}{} },
		tick:     func(result string, err error) { h.ticks <- tickRecord{result, err} },
		logger:   slog.New(slog.DiscardHandler),
		clock:    h.clock,
	}))
	h.cancel = cancel
	t.Cleanup(cancel)
	go func() { h.done <- w.Run(ctx) }()
	return h
}

func TestRunEveryTimingAndProgress(t *testing.T) {
	const interval = 10 * time.Second
	ticked := make(chan struct{}, 10)
	h := startRunEvery(t, RunEvery(interval, time.Second, func(ctx context.Context) error {
		ticked <- struct{}{}
		return nil
	}))

	// Progress is reported at the start, so a stall is measured from there.
	<-h.progress

	// The first tick is delayed by a random amount in [0, interval) so that many
	// leaderships gained at once do not tick at once.
	first := h.clock.nextTimerDuration(t)
	require.GreaterOrEqual(t, first, time.Duration(0))
	require.Less(t, first, interval)

	h.clock.Advance(first)
	<-ticked
	require.Equal(t, tickRecord{result: "ok"}, <-h.ticks)
	<-h.progress

	// Later ticks are interval ±10 % after the previous tick ended: never
	// overlapping and never catching up.
	next := h.clock.nextTimerDuration(t)
	require.GreaterOrEqual(t, next, 9*time.Second)
	require.LessOrEqual(t, next, 11*time.Second)

	h.cancel()
	require.NoError(t, <-h.done)
}

func TestRunEveryContinuesAfterErrors(t *testing.T) {
	calls := 0
	h := startRunEvery(t, RunEvery(time.Second, time.Second, func(ctx context.Context) error {
		calls++
		if calls == 1 {
			return errors.New("boom")
		}
		return nil
	}))

	for range 2 {
		d := h.clock.nextTimerDuration(t)
		h.clock.Advance(d)
	}
	first := <-h.ticks
	require.Equal(t, "error", first.result)
	require.EqualError(t, first.err, "boom")
	require.Equal(t, tickRecord{result: "ok"}, <-h.ticks)

	h.cancel()
	require.NoError(t, <-h.done)
}

func TestRunEveryTimesOutAHangingTick(t *testing.T) {
	h := startRunEvery(t, RunEvery(time.Second, 30*time.Millisecond, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}))

	h.clock.Advance(h.clock.nextTimerDuration(t))
	got := <-h.ticks
	require.Equal(t, "timeout", got.result)

	// A tick that overran its timeout still marks progress when it ends, so a
	// slow tick is not mistaken for a hang.
	select {
	case <-h.progress:
	case <-time.After(5 * time.Second):
		t.Fatal("no progress after the tick")
	}
	h.cancel()
	require.NoError(t, <-h.done)
}

// A tick that ends because the worker was halted, or because leadership moved
// before the supervisor cancelled it, is the end of a tick, not a failure: it is
// neither counted nor logged nor kept as the worker's last error.
func TestRunEveryIgnoresStopSignalsFromTheGate(t *testing.T) {
	for name, stopErr := range map[string]error{
		"halted":             ErrWorkerHalted,
		"halted wrapped":     fmt.Errorf("proposing: %w", ErrWorkerHalted),
		"not leader":         ErrNotLeader,
		"not leader wrapped": fmt.Errorf("proposing: %w: %w", ErrNotLeader, errors.New("raft: leadership lost")),
	} {
		t.Run(name, func(t *testing.T) {
			called := make(chan struct{}, 1)
			h := startRunEvery(t, RunEvery(time.Second, time.Second, func(ctx context.Context) error {
				called <- struct{}{}
				return stopErr
			}))

			h.clock.Advance(h.clock.nextTimerDuration(t))
			<-called
			select {
			case got := <-h.ticks:
				t.Fatalf("a stop signal must not be recorded as a tick, got %+v", got)
			case <-time.After(100 * time.Millisecond):
			}
			h.cancel()
			require.NoError(t, <-h.done)
		})
	}
}

// A worker that runs on every replica and proposes is misplaced, and retrying
// cannot help: it ends with the error instead of failing tick after tick as if it
// were alive. The failed tick is still recorded, so the worker's state carries
// the reason.
func TestRunEveryEndsAWorkerThatIsReadOnly(t *testing.T) {
	for name, err := range map[string]error{
		"direct":  ErrWorkerReadOnly,
		"wrapped": fmt.Errorf("updating: %w", ErrWorkerReadOnly),
	} {
		t.Run(name, func(t *testing.T) {
			ticks := 0
			h := startRunEvery(t, RunEvery(time.Second, time.Second, func(ctx context.Context) error {
				ticks++
				return err
			}))

			h.clock.Advance(h.clock.nextTimerDuration(t))
			require.Equal(t, tickRecord{result: "error", err: err}, <-h.ticks)
			select {
			case got := <-h.done:
				require.ErrorIs(t, got, ErrWorkerReadOnly)
			case <-time.After(5 * time.Second):
				t.Fatal("the worker kept running after proposing from a replica worker")
			}
			require.Equal(t, 1, ticks)
		})
	}
}

func TestRunEveryReturnsPromptlyWhenCancelledWhileWaiting(t *testing.T) {
	h := startRunEvery(t, RunEvery(time.Hour, time.Second, func(ctx context.Context) error { return nil }))
	h.clock.nextTimerDuration(t)
	h.cancel()
	select {
	case err := <-h.done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
}

func TestRunEveryRejectsBadArguments(t *testing.T) {
	fn := func(context.Context) error { return nil }
	require.Panics(t, func() { RunEvery(0, time.Second, fn) })
	require.Panics(t, func() { RunEvery(time.Second, 0, fn) })
	require.Panics(t, func() { RunEvery(time.Second, time.Second, nil) })
}

func TestJitterStaysWithinTenPercent(t *testing.T) {
	for range 1000 {
		d := jittered(10 * time.Second)
		require.GreaterOrEqual(t, d, 9*time.Second)
		require.LessOrEqual(t, d, 11*time.Second)
	}
	require.Equal(t, time.Duration(3), jittered(3), "tiny intervals are left alone")
}
