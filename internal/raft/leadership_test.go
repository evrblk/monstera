package raft

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/store"
)

// newTestRaft starts a single-replica Raft group over core. When bootstrap is
// true the replica elects itself leader before the call returns; otherwise it
// stays a follower of a group that does not exist yet.
func newTestRaft(t *testing.T, core AppCore, bootstrap bool) *Raft {
	t.Helper()

	raftStore, err := store.NewBadgerInMemoryStore()
	require.NoError(t, err)
	t.Cleanup(raftStore.Close)

	r := NewRaft(t.TempDir(), "node_1", "Core", "s1", "r1", core, &nopTransport{}, raftStore, false, 5*time.Second, 30*time.Second)
	t.Cleanup(func() { _ = r.Close() })

	if bootstrap {
		require.NoError(t, r.Bootstrap([]RaftServer{{ReplicaId: "r1", NodeId: "node_1"}}))
		require.Eventually(t, func() bool { return r.GetRaftState() == Leader }, 10*time.Second, 20*time.Millisecond)
	}
	return r
}

func TestLeaderPrimitives(t *testing.T) {
	r := newTestRaft(t, nopAppCore{}, true)

	term := r.CurrentTerm()
	require.NotZero(t, term)

	select {
	case leading := <-r.LeadershipSignal():
		require.True(t, leading)
	case <-time.After(5 * time.Second):
		t.Fatal("no leadership signal after election")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, r.Barrier(ctx, time.Second))

	resp, err := r.Enqueue([]byte("x"), time.Second).Wait()
	require.NoError(t, err)
	require.Nil(t, resp)

	require.Equal(t, term, r.CurrentTerm(), "a steady leader keeps its term")
}

func TestFollowerRejectsFast(t *testing.T) {
	r := newTestRaft(t, nopAppCore{}, false)
	require.NotEqual(t, Leader, r.GetRaftState())

	start := time.Now()
	err := r.Barrier(context.Background(), time.Second)
	require.ErrorIs(t, err, ErrNotLeader)

	_, err = r.Enqueue([]byte("x"), time.Second).Wait()
	require.ErrorIs(t, err, ErrNotLeader)
	require.Less(t, time.Since(start), 2*time.Second, "a non-leader must not make callers wait")
}

// blockingAppCore blocks the FSM thread in Apply until released, so entries
// queue up behind it and a barrier cannot resolve.
type blockingAppCore struct {
	nopAppCore
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingAppCore) Apply(index uint64, request []byte) any {
	b.once.Do(func() { close(b.started) })
	<-b.release
	return "applied"
}

func TestBarrierWaitIsBoundedByContext(t *testing.T) {
	core := &blockingAppCore{started: make(chan struct{}), release: make(chan struct{})}
	r := newTestRaft(t, core, true)

	pending := r.Enqueue([]byte("x"), time.Second)
	select {
	case <-core.started:
	case <-time.After(5 * time.Second):
		t.Fatal("update never reached the FSM")
	}

	// The FSM thread is stuck, so the barrier is accepted but cannot be
	// applied: only the context ends the wait.
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := r.Barrier(ctx, time.Second)
	require.True(t, errors.Is(err, context.DeadlineExceeded), "got %v", err)
	require.Less(t, time.Since(start), 2*time.Second)

	close(core.release)
	resp, err := pending.Wait()
	require.NoError(t, err)
	require.Equal(t, "applied", resp)
}
