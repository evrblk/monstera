package monstera

import (
	"context"
	"errors"
	"io"
	"log"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
	"github.com/evrblk/monstera/internal/replication"
	"github.com/evrblk/monstera/internal/replication/replicationpb"
)

// fakeSplitParent serves a fixed parent log to the splitter.
type fakeSplitParent struct {
	entries map[uint64]raft.LogEntry
	applied uint64
}

var _ splitParent = (*fakeSplitParent)(nil)

func (p *fakeSplitParent) GetShardId() string { return "p" }

func (p *fakeSplitParent) GetRaftStats() raft.RaftStats {
	return raft.RaftStats{AppliedIndex: p.applied}
}

func (p *fakeSplitParent) GetLogEntry(index uint64) (raft.LogEntry, error) {
	e, ok := p.entries[index]
	if !ok {
		return raft.LogEntry{}, raft.ErrLogEntryNotFound
	}
	return e, nil
}

func (p *fakeSplitParent) TakeAndOpenSnapshot() (raft.SnapshotMetadata, io.ReadCloser, error) {
	return raft.SnapshotMetadata{}, nil, errors.New("the seed has a base already: no snapshot expected")
}

func (p *fakeSplitParent) frozenAt() uint64 { return 0 }

// seededCounterCore is a persisted core whose update is not idempotent: it
// counts the updates it receives and records the index of the last one. The
// object stands for the child's durable store, so it outlives the splitters that
// are built over it.
type seededCounterCore struct {
	nopSplitCore
	count        int
	applied      uint64
	appliedIndex func() (uint64, error)
}

func (c *seededCounterCore) Update(index uint64, req []byte, log *slog.Logger) (*UpdateResponse, error) {
	c.count++
	c.applied = index
	return &UpdateResponse{}, nil
}

func (c *seededCounterCore) AppliedIndex() (uint64, error) {
	if c.appliedIndex != nil {
		return c.appliedIndex()
	}
	return c.applied, nil
}

// splitResumeFixture is a parent replica "p" split into children "c1"
// ([0, 0x7fffffff]) and "c2" (the rest), both PersistedExclusive, with their
// seeds based at parent index baseIndex.
type splitResumeFixture struct {
	t         *testing.T
	parent    *fakeSplitParent
	seeders   map[string]*raft.Seeder
	cores     map[string]*seededCounterCore
	baseIndex uint64
	// owned lists the parent indexes of the updates each child must receive.
	owned map[string][]uint64
}

func newSplitResumeFixture(t *testing.T, baseIndex, lastIndex uint64) *splitResumeFixture {
	t.Helper()

	f := &splitResumeFixture{
		t:         t,
		parent:    &fakeSplitParent{entries: map[uint64]raft.LogEntry{}},
		seeders:   map[string]*raft.Seeder{},
		cores:     map[string]*seededCounterCore{},
		baseIndex: baseIndex,
		owned:     map[string][]uint64{},
	}

	stores, err := raft.OpenStores("", raft.StoreInMemory)
	require.NoError(t, err)
	t.Cleanup(stores.Close)
	for _, id := range []string{"c1", "c2"} {
		raftStore, err := stores.ForReplica(id + "_r1")
		require.NoError(t, err)
		f.seeders[id] = raft.NewSeeder(t.TempDir(), id+"_r1", raftStore)
		f.cores[id] = &seededCounterCore{}
		require.NoError(t, f.seeders[id].SetCatchUpIndex(baseIndex))
	}

	codec := &replication.ProtoCommandCodec{}
	encode := func(cmd *replicationpb.MonsteraCommand) []byte {
		b, err := codec.Encode(cmd)
		require.NoError(t, err)
		return b
	}
	for i := baseIndex + 1; i <= lastIndex; i++ {
		switch {
		case i%7 == 0:
			// A Raft-internal entry (a membership change, a barrier).
			f.parent.entries[i] = raft.LogEntry{Index: i}
		case i%5 == 0:
			// A shard-wide update: every child receives it.
			f.parent.entries[i] = raft.LogEntry{Index: i, IsCommand: true, Data: encode(&replicationpb.MonsteraCommand{
				Type:    replicationpb.CommandType_COMMAND_TYPE_UPDATE,
				Routing: replicationpb.CommandRouting_COMMAND_ROUTING_SHARD_WIDE,
				Payload: []byte("x"),
			})}
			f.owned["c1"] = append(f.owned["c1"], i)
			f.owned["c2"] = append(f.owned["c2"], i)
		default:
			// A sharded update: the child owning the key receives it.
			child, key := "c1", uint32(1)
			if i%2 == 1 {
				child, key = "c2", 0x80000001
			}
			f.parent.entries[i] = raft.LogEntry{Index: i, IsCommand: true, Data: encode(&replicationpb.MonsteraCommand{
				Type:     replicationpb.CommandType_COMMAND_TYPE_UPDATE,
				Routing:  replicationpb.CommandRouting_COMMAND_ROUTING_SHARDED,
				ShardKey: key,
				Payload:  []byte("x"),
			})}
			f.owned[child] = append(f.owned[child], i)
		}
	}
	f.parent.applied = lastIndex
	return f
}

// newSplitter builds a fresh splitter over the fixture's durable state, as a
// restarted node does.
func (f *splitResumeFixture) newSplitter() *splitter {
	shards := map[string]*cluster.Shard{
		"c1": {Id: "c1", LowerBound: 0x00000000, UpperBound: 0x7fffffff, Replicas: []*cluster.Replica{{Id: "c1_r1", NodeId: "node_1"}}},
		"c2": {Id: "c2", LowerBound: 0x80000000, UpperBound: 0xffffffff, Replicas: []*cluster.Replica{{Id: "c2_r1", NodeId: "node_1"}}},
	}
	var children []*splitChild
	for _, id := range []string{"c1", "c2"} {
		children = append(children, &splitChild{
			shard:   shards[id],
			dormant: &dormantReplica{shardId: id, replicaId: id + "_r1", seeder: f.seeders[id]},
		})
	}
	factory := func(shard *cluster.Shard, _ *cluster.Replica) ApplicationCore { return f.cores[shard.Id] }
	return newSplitter(f.parent, CoreTypePersistedExclusive, children, factory, nil, log.New(io.Discard, "", 0))
}

// requireSeededExactlyOnce checks that every child core received each update it
// owns up to lastIndex once: the count and the recorded index agree.
func (f *splitResumeFixture) requireSeededExactlyOnce(lastIndex uint64) {
	f.t.Helper()
	for id, core := range f.cores {
		var want []uint64
		for _, i := range f.owned[id] {
			if i <= lastIndex {
				want = append(want, i)
			}
		}
		require.Len(f.t, want, core.count, "child %s: every update it owns exactly once", id)
		require.EqualValues(f.t, want[len(want)-1], core.applied, "child %s", id)
	}
}

// The seed progress (catchUpIndex) is written after a batch is applied to the
// child core, so a crash in between leaves the core ahead of it and the batch is
// offered again on resume. The child core's applied index is what keeps it from
// being applied twice.
func TestSplitterResumeDoesNotReapplyUpdatesTheChildCoreHolds(t *testing.T) {
	const base, crashPoint, last = 10, 20, 60

	f := newSplitResumeFixture(t, base, last)

	// A first run seeds up to crashPoint and records its progress.
	f.parent.applied = crashPoint
	require.NoError(t, f.newSplitter().step(context.Background()))
	f.requireSeededExactlyOnce(crashPoint)
	for id, seeder := range f.seeders {
		got, err := seeder.CatchUpIndex()
		require.NoError(t, err)
		require.EqualValues(t, crashPoint, got, "child %s", id)
	}

	// The node crashed before the progress write of that batch landed: durable
	// progress is still at the base while the cores hold the batch.
	for _, seeder := range f.seeders {
		require.NoError(t, seeder.SetCatchUpIndex(base))
	}

	// The restarted splitter is offered (base, last] again: the part the cores
	// hold must be skipped and the rest applied.
	f.parent.applied = last
	require.NoError(t, f.newSplitter().step(context.Background()))
	f.requireSeededExactlyOnce(last)
	for id, seeder := range f.seeders {
		got, err := seeder.CatchUpIndex()
		require.NoError(t, err)
		require.EqualValues(t, last, got, "child %s", id)
	}
}

// Within one run the same happens when a progress write fails: the splitter
// keeps its in-memory progress, the next pass offers the batch again.
func TestSplitterRetryDoesNotReapplyUpdatesTheChildCoreHolds(t *testing.T) {
	const base, last = 10, 40

	f := newSplitResumeFixture(t, base, last)
	s := f.newSplitter()
	require.NoError(t, s.step(context.Background()))
	f.requireSeededExactlyOnce(last)

	for _, ch := range s.children {
		ch.seeded = base
	}
	require.NoError(t, s.step(context.Background()))
	f.requireSeededExactlyOnce(last)
}

// A child core that cannot say what it holds must stop seeding with an error,
// not apply the batch blind.
func TestSplitterFailingChildAppliedIndexStopsSeeding(t *testing.T) {
	f := newSplitResumeFixture(t, 10, 30)
	f.cores["c2"].appliedIndex = func() (uint64, error) { return 0, errors.New("disk on fire") }

	err := f.newSplitter().step(context.Background())
	require.ErrorContains(t, err, "applied index")
	require.ErrorContains(t, err, "disk on fire")
	require.Zero(t, f.cores["c2"].count, "nothing may be applied to a child whose applied index is unknown")
}
