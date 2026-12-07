package monstera

import (
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
)

// A worker registration the node cannot accept fails replica creation with an
// error, before any Raft instance exists.
func TestNewReplicaRejectsBadWorkerRegistrations(t *testing.T) {
	for name, specs := range map[string][]ShardWorkerSpec{
		"bad name":   {{Name: "bad name", New: func(WorkerHost) ShardWorker { return nil }}},
		"duplicate":  {{Name: "a", New: func(WorkerHost) ShardWorker { return nil }}, {Name: "a", New: func(WorkerHost) ShardWorker { return nil }}},
		"no factory": {{Name: "a"}},
	} {
		t.Run(name, func(t *testing.T) {
			core := &coreWithWorkers{specs: specs}
			rep, err := newReplica(t.TempDir(), "app", "s1", "r1", "n1", core, nil, raft.ReplicaStore{}, false, 0, 0, raft.Timeouts{},
				CoreLogPolicy{}, nil, nil, "Core", &cluster.Shard{Id: "s1"}, nil)
			require.Error(t, err)
			require.Nil(t, rep)
		})
	}
}

type coreWithWorkers struct {
	ApplicationCore
	specs []ShardWorkerSpec
}

func (c *coreWithWorkers) ShardWorkers() []ShardWorkerSpec { return c.specs }

// stubCore is the least ApplicationCore the adapter needs to be closed.

type stubCore struct {
	ApplicationCore
	closed atomic.Bool
}

func (c *stubCore) Close() { c.closed.Store(true) }

// Closing the core waits for a worker read that is running, but not forever: a
// read that never returns must not hold the node lock hostage.
func TestCoreCloseWaitsForReadsButIsBounded(t *testing.T) {
	t.Run("clean when nothing is reading", func(t *testing.T) {
		core := &stubCore{}
		a := &appCoreAdapter{core: core, closeWait: time.Second}
		require.True(t, a.Close())
		require.True(t, core.closed.Load())
		require.ErrorIs(t, a.readLocal(func(*slog.Logger) error { return nil }), ErrWorkerHalted)
	})

	t.Run("waits for a short read", func(t *testing.T) {
		core := &stubCore{}
		a := &appCoreAdapter{core: core, closeWait: 5 * time.Second}
		inRead := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, a.readLocal(func(*slog.Logger) error {
				close(inRead)
				time.Sleep(100 * time.Millisecond)
				require.False(t, core.closed.Load(), "the core was closed under a running read")
				return nil
			}))
		}()
		<-inRead
		require.True(t, a.Close())
		wg.Wait()
		require.True(t, core.closed.Load())
	})

	t.Run("gives up on a read that never returns", func(t *testing.T) {
		core := &stubCore{}
		a := &appCoreAdapter{core: core, closeWait: 80 * time.Millisecond}
		inRead := make(chan struct{})
		release := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = a.readLocal(func(*slog.Logger) error {
				close(inRead)
				<-release
				return nil
			})
		}()
		<-inRead

		start := time.Now()
		require.False(t, a.Close(), "a stuck read is reported")
		require.Less(t, time.Since(start), 2*time.Second)
		require.True(t, core.closed.Load())

		// New reads fail at once; they do not queue behind the stuck one.
		require.ErrorIs(t, a.readLocal(func(*slog.Logger) error { return nil }), ErrWorkerHalted)

		close(release)
		<-done
	})
}
