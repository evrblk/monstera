package codegen

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/integration_test/codegen/types"
	mrpc "github.com/evrblk/monstera/rpc"
)

// testCore is a small MyCoreCoreApi: Update1 stores a value under its field,
// Update2 counts, and the reads report what was stored.
type testCore struct {
	mu      sync.Mutex
	values  map[string]string
	counter int
	// applied counts the Update2 calls that reached the core, by request field.
	applied map[string]int
}

var _ MyCoreCoreApi = (*testCore)(nil)

func newTestCore() *testCore {
	return &testCore{values: map[string]string{}, applied: map[string]int{}}
}

// appliedFrom is how many Update2 calls with the given field reached the core.
func (c *testCore) appliedFrom(field string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applied[field]
}

func (c *testCore) AppliedIndex() (uint64, error)              { return 0, nil }
func (c *testCore) Snapshot() monstera.ApplicationCoreSnapshot { return nil }
func (c *testCore) Restore(...io.ReadCloser) error             { return nil }
func (c *testCore) Close()                                     {}

func (c *testCore) Read1(req *Read1Request, log *slog.Logger) (*Read1Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return &Read1Response{Payload: &types.Read1Response{Field: c.values[req.Payload.Field]}}, nil
}

func (c *testCore) Read2(req *Read2Request, log *slog.Logger) (*Read2Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if req.Payload.Field == "app-error" {
		return &Read2Response{ApplicationError: mrpc.NewError(mrpc.InvalidRequest, "read refused")}, nil
	}
	return &Read2Response{Payload: &types.Read2Response{Field: strconv.Itoa(c.counter)}}, nil
}

func (c *testCore) Read3(req *Read3Request, log *slog.Logger) (*Read3Response, error) {
	return &Read3Response{Payload: &types.Read3Response{}}, nil
}

func (c *testCore) Update1(req *Update1Request, log *slog.Logger) (*Update1Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values[req.Payload.Field] = "set"
	return &Update1Response{Payload: &types.Update1Response{Field: "u1:" + req.Payload.Field}}, nil
}

func (c *testCore) Update2(req *Update2Request, log *slog.Logger) (*Update2Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if req.Payload.Field == "app-error" {
		return &Update2Response{ApplicationError: mrpc.NewError(mrpc.InvalidRequest, "update refused")}, nil
	}
	c.counter++
	c.applied[req.Payload.Field]++
	return &Update2Response{Payload: &types.Update2Response{Field: strconv.Itoa(c.counter)}}, nil
}

func (c *testCore) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counter
}

// keyField builds a request field whose shard key is key.
func keyField(key cluster.ShardKey) string {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(key))
	return string(b) + "-payload"
}

// fakeHost is a WorkerHost over a clustered adapter: Propose dispatches the
// replicated bytes into the adapter exactly as the Raft FSM would.
type fakeHost struct {
	adapter *MyCoreCoreAdapter
	shard   *cluster.Shard

	mu        sync.Mutex
	proposals int
	hasKeys   []bool
	reads     int
}

var _ monstera.WorkerHost = (*fakeHost)(nil)

func (h *fakeHost) Shard() *cluster.Shard { return h.shard }
func (h *fakeHost) ReplicaId() string     { return "replica" }
func (h *fakeHost) Logger() *slog.Logger  { return slog.Default() }
func (h *fakeHost) Progress()             {}

func (h *fakeHost) ReadLocal(fn func(log *slog.Logger) error) error {
	h.mu.Lock()
	h.reads++
	h.mu.Unlock()
	return fn(slog.Default())
}

func (h *fakeHost) Propose(ctx context.Context, rpcRequest []byte, key cluster.ShardKey, hasKey bool) ([]byte, error) {
	h.mu.Lock()
	h.proposals++
	h.hasKeys = append(h.hasKeys, hasKey)
	h.mu.Unlock()
	resp, err := h.adapter.Update(0, rpcRequest, slog.Default())
	if err != nil {
		return nil, err
	}
	return resp.Data, nil
}

// envFor builds the env of a worker registered on a clustered adapter over core
// for the lower half of the keyspace.
func envFor(t *testing.T, core *testCore) (*MyCoreWorkerEnv, *fakeHost) {
	t.Helper()
	var env *MyCoreWorkerEnv
	adapter := NewMyCoreCoreAdapter("node", "shard", "replica", 0, 0x7fffffff, core,
		WithMyCoreShardWorker("w", func(e *MyCoreWorkerEnv) monstera.ShardWorker {
			env = e
			return nopWorker{}
		}))

	host := &fakeHost{
		adapter: adapter,
		shard:   &cluster.Shard{Id: "shard", LowerBound: 0, UpperBound: 0x7fffffff, State: cluster.ShardState_SHARD_STATE_ACTIVE},
	}
	specs := adapter.ShardWorkers()
	require.Len(t, specs, 1)
	require.Equal(t, "w", specs[0].Name)
	specs[0].New(host)
	require.NotNil(t, env)
	return env, host
}

type nopWorker struct{}

func (nopWorker) Run(ctx context.Context) error { <-ctx.Done(); return nil }

func TestAdapterWithoutWorkersHasNoSpecs(t *testing.T) {
	adapter := NewMyCoreCoreAdapter("node", "shard", "replica", 0, 0xffffffff, newTestCore())
	require.Empty(t, adapter.ShardWorkers(), "a core without workers costs nothing")
}

func TestAdapterRegistersSeveralWorkersInOrder(t *testing.T) {
	adapter := NewMyCoreCoreAdapter("node", "shard", "replica", 0, 0xffffffff, newTestCore(),
		WithMyCoreShardWorker("first", func(*MyCoreWorkerEnv) monstera.ShardWorker { return nopWorker{} }),
		WithMyCoreShardWorker("second", func(*MyCoreWorkerEnv) monstera.ShardWorker { return nopWorker{} }),
	)
	specs := adapter.ShardWorkers()
	require.Len(t, specs, 2)
	require.Equal(t, "first", specs[0].Name)
	require.Equal(t, "second", specs[1].Name)
}

func TestWorkerEnvProposesThroughTheHost(t *testing.T) {
	core := newTestCore()
	env, host := envFor(t, core)

	require.Equal(t, "shard", env.Shard.Id)

	// A sharded update inside the shard's bounds is proposed, with its key.
	resp, err := env.Updater.Update1(context.Background(), &types.Update1Request{Field: keyField(5)})
	require.NoError(t, err)
	require.Equal(t, "u1:"+keyField(5), resp.Field)
	require.Equal(t, "set", core.values[keyField(5)])
	require.Equal(t, []bool{true}, host.hasKeys)

	// An unsharded update is proposed shard-wide, without a key.
	resp2, err := env.Updater.Update2(context.Background(), &types.Update2Request{Field: "x"})
	require.NoError(t, err)
	require.Equal(t, "1", resp2.Field)
	require.Equal(t, []bool{true, false}, host.hasKeys)
}

func TestWorkerUpdaterRejectsKeysOutsideTheShardBeforeProposing(t *testing.T) {
	core := newTestCore()
	env, host := envFor(t, core)

	_, err := env.Updater.Update1(context.Background(), &types.Update1Request{Field: keyField(0x80000000)})
	var rpcErr *mrpc.Error
	require.True(t, errors.As(err, &rpcErr), "got %v", err)
	require.Equal(t, mrpc.InvalidRequest, rpcErr.Code)
	require.Zero(t, host.proposals, "an out-of-range write never becomes a proposal")
	require.Empty(t, core.values)
}

func TestWorkerUpdaterValidatesAndMapsApplicationErrors(t *testing.T) {
	core := newTestCore()
	env, host := envFor(t, core)

	_, err := env.Updater.Update2(context.Background(), &types.Update2Request{Field: "invalid"})
	var rpcErr *mrpc.Error
	require.True(t, errors.As(err, &rpcErr))
	require.Equal(t, mrpc.InvalidRequest, rpcErr.Code)
	require.Zero(t, host.proposals, "an invalid request is not proposed")

	// An application error from the core reaches the worker as an error.
	_, err = env.Updater.Update2(context.Background(), &types.Update2Request{Field: "app-error"})
	require.True(t, errors.As(err, &rpcErr))
	require.Equal(t, "update refused", rpcErr.Message)
	require.Equal(t, 1, host.proposals)
	require.Zero(t, core.count())
}

func TestWorkerReaderReadsThroughReadLocal(t *testing.T) {
	core := newTestCore()
	core.values[keyField(7)] = "stored"
	env, host := envFor(t, core)

	resp, err := env.Reader.Read1(context.Background(), &types.Read1Request{Field: keyField(7)})
	require.NoError(t, err)
	require.Equal(t, "stored", resp.Field)
	require.Equal(t, 1, host.reads)

	// Unsharded read of the shard's own state.
	resp2, err := env.Reader.Read2(context.Background(), &types.Read2Request{})
	require.NoError(t, err)
	require.Equal(t, "0", resp2.Field)

	// Application errors are mapped as for a client.
	_, err = env.Reader.Read2(context.Background(), &types.Read2Request{Field: "app-error"})
	var rpcErr *mrpc.Error
	require.True(t, errors.As(err, &rpcErr))
	require.Equal(t, "read refused", rpcErr.Message)

	// A key outside the shard is rejected without touching the core.
	reads := host.reads
	_, err = env.Reader.Read1(context.Background(), &types.Read1Request{Field: keyField(0xffffffff)})
	require.True(t, errors.As(err, &rpcErr))
	require.Equal(t, reads, host.reads)

	// A cancelled context stops a read before it starts.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = env.Reader.Read2(ctx, &types.Read2Request{})
	require.ErrorIs(t, err, context.Canceled)
}

func TestNonclusteredStubRunsWorkersPerShard(t *testing.T) {
	cores := map[string]*testCore{}
	var mu sync.Mutex
	bounds := map[string][2]cluster.ShardKey{}
	started := make(chan struct{}, 8)

	factory := &MyStubNonclusteredApplicationCoresFactory{
		MyCoreCoreFactoryFunc: func(shardId string, lower, upper cluster.ShardKey) MyCoreCoreApi {
			core := newTestCore()
			mu.Lock()
			cores[shardId] = core
			mu.Unlock()
			return core
		},
		MyCoreWorkers: []MyCoreWorkerRegistration{{
			Name: "ticker",
			New: func(env *MyCoreWorkerEnv) monstera.ShardWorker {
				mu.Lock()
				bounds[env.Shard.Id] = [2]cluster.ShardKey{env.Shard.LowerKey(), env.Shard.UpperKey()}
				mu.Unlock()
				return monstera.RunEvery(10*time.Millisecond, time.Second, func(ctx context.Context) error {
					select {
					case started <- struct{}{}:
					default:
					}
					// A read of the shard's own state and a write through its updater.
					if _, err := env.Reader.Read2(ctx, &types.Read2Request{}); err != nil {
						return err
					}
					_, err := env.Updater.Update2(ctx, &types.Update2Request{Field: "tick"})
					return err
				})
			},
		}},
	}
	stub := NewMyStubNonclusteredStub(2, factory, slog.Default())

	// Nothing runs before Start.
	time.Sleep(50 * time.Millisecond)
	for _, c := range cores {
		require.Zero(t, c.count())
	}

	stub.Start()
	stub.Start() // idempotent
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		if len(cores) != 2 {
			return false
		}
		for _, c := range cores {
			if c.count() < 3 {
				return false
			}
		}
		return true
	}, 10*time.Second, 5*time.Millisecond, "every shard's worker ticks")

	// The workers got their own shards' bounds, which partition the keyspace.
	mu.Lock()
	require.Len(t, bounds, 2)
	var spans [][2]cluster.ShardKey
	for _, b := range bounds {
		spans = append(spans, b)
	}
	mu.Unlock()
	require.ElementsMatch(t, [][2]cluster.ShardKey{{0, 0x7fffffff}, {0x80000000, 0xffffffff}}, spans)

	stub.Stop()
	stub.Stop() // idempotent

	mu.Lock()
	frozen := map[string]int{}
	for id, c := range cores {
		frozen[id] = c.count()
	}
	mu.Unlock()
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	for id, c := range cores {
		require.Equal(t, frozen[id], c.count(), "no worker writes after Stop")
	}
}

func TestNonclusteredStubWithoutWorkersStartsAndStopsCleanly(t *testing.T) {
	stub := NewMyStubNonclusteredStub(1, &MyStubNonclusteredApplicationCoresFactory{
		MyCoreCoreFactoryFunc: func(string, cluster.ShardKey, cluster.ShardKey) MyCoreCoreApi { return newTestCore() },
	}, nil)
	stub.Start()
	stub.Stop()
}

func TestAdapterRegistersPlacementsFromOptions(t *testing.T) {
	factory := func(*MyCoreWorkerEnv) monstera.ShardWorker { return nopWorker{} }
	adapter := NewMyCoreCoreAdapter("node", "shard", "replica", 0, 0xffffffff, newTestCore(),
		WithMyCoreShardWorker("default", factory),
		WithMyCoreShardWorker("leader", factory, monstera.OnLeader()),
		WithMyCoreShardWorker("everywhere", factory, monstera.OnEveryReplica()),
		WithMyCoreShardWorker("last-wins", factory, monstera.OnEveryReplica(), monstera.OnLeader()),
	)

	got := adapter.ShardWorkers()
	require.Len(t, got, 4)
	for i, want := range []struct {
		name      string
		placement monstera.WorkerPlacement
	}{
		{"default", monstera.PlacementLeader},
		{"leader", monstera.PlacementLeader},
		{"everywhere", monstera.PlacementEveryReplica},
		{"last-wins", monstera.PlacementLeader},
	} {
		require.Equal(t, want.name, got[i].Name)
		require.Equal(t, want.placement, got[i].Placement, want.name)
	}
}

func TestWorkerEnvKnowsItsReplica(t *testing.T) {
	env, _ := envFor(t, newTestCore())
	require.Equal(t, "replica", env.ReplicaId)
}

// The nonclustered stub has one replica per shard. A worker registered for every
// replica runs once per shard there, reads, and cannot write, as in a cluster,
// while a leader worker next to it still writes. Proposing from the replica
// worker ends it, and the stub restarts it with backoff.
func TestNonclusteredStubRunsReplicaPlacementReadOnly(t *testing.T) {
	var mu sync.Mutex
	replicaIds := map[string]string{} // shard id -> replica id seen by the observer
	proposeErrs := make(chan error, 16)
	reads := make(chan struct{}, 64)

	factory := &MyStubNonclusteredApplicationCoresFactory{
		MyCoreCoreFactoryFunc: func(string, cluster.ShardKey, cluster.ShardKey) MyCoreCoreApi { return newTestCore() },
		MyCoreWorkers: []MyCoreWorkerRegistration{
			{
				Name:      "observer",
				Placement: monstera.PlacementEveryReplica,
				New: func(env *MyCoreWorkerEnv) monstera.ShardWorker {
					mu.Lock()
					replicaIds[env.Shard.Id] = env.ReplicaId
					mu.Unlock()
					return monstera.RunEvery(10*time.Millisecond, time.Second, func(ctx context.Context) error {
						if _, err := env.Reader.Read2(ctx, &types.Read2Request{}); err != nil {
							return err
						}
						select {
						case reads <- struct{}{}:
						default:
						}
						// Misplaced on purpose: an observer that writes.
						_, err := env.Updater.Update2(ctx, &types.Update2Request{Field: "from observer"})
						select {
						case proposeErrs <- err:
						default:
						}
						return err
					})
				},
			},
			{
				Name: "writer",
				New: func(env *MyCoreWorkerEnv) monstera.ShardWorker {
					return monstera.RunEvery(10*time.Millisecond, time.Second, func(ctx context.Context) error {
						_, err := env.Updater.Update2(ctx, &types.Update2Request{Field: "from writer"})
						return err
					})
				},
			},
		},
	}
	stub := NewMyStubNonclusteredStub(2, factory, slog.Default())
	stub.Start()
	t.Cleanup(stub.Stop)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(replicaIds) == 2 && len(reads) >= 2
	}, 10*time.Second, 5*time.Millisecond, "the observer runs once per shard")

	select {
	case err := <-proposeErrs:
		require.ErrorIs(t, err, monstera.ErrWorkerReadOnly)
	case <-time.After(10 * time.Second):
		t.Fatal("the observer never tried to write")
	}

	mu.Lock()
	for shardId, replicaId := range replicaIds {
		require.Equal(t, shardId, replicaId, "the stub's one replica is named after its shard")
	}
	mu.Unlock()

	// The leader worker next to the observer keeps writing, and nothing from the
	// observer, which tried every tick, ever reached a core.
	adapters := stub.myCoreCores
	require.Eventually(t, func() bool {
		for _, a := range adapters {
			if a.core.(*testCore).appliedFrom("from writer") < 3 {
				return false
			}
		}
		return true
	}, 10*time.Second, 5*time.Millisecond, "the leader worker writes")
	for _, a := range adapters {
		require.Zero(t, a.core.(*testCore).appliedFrom("from observer"))
	}
}
