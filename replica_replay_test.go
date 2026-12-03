package monstera

import (
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
	"github.com/evrblk/monstera/internal/replication"
	"github.com/evrblk/monstera/internal/replication/replicationpb"
	"github.com/evrblk/monstera/store"
)

// recordingCore records the log index of every Update it receives.
type recordingCore struct {
	ApplicationCore
	appliedIndex    uint64
	appliedIndexErr error
	updates         []uint64
}

func (c *recordingCore) AppliedIndex() (uint64, error) { return c.appliedIndex, c.appliedIndexErr }

func (c *recordingCore) Update(index uint64, req []byte, log *slog.Logger) (*UpdateResponse, error) {
	c.updates = append(c.updates, index)
	return &UpdateResponse{Data: req}, nil
}

func encodeCommand(t *testing.T, cmd *replicationpb.MonsteraCommand) []byte {
	t.Helper()
	b, err := (&replication.ProtoCommandCodec{}).Encode(cmd)
	require.NoError(t, err)
	return b
}

func updateCommand(t *testing.T, payload string) []byte {
	return encodeCommand(t, &replicationpb.MonsteraCommand{
		Type:    replicationpb.CommandType_COMMAND_TYPE_UPDATE,
		Payload: []byte(payload),
	})
}

// After a restart Raft replays the log from its last snapshot. Updates at or
// below the core's durable applied index are skipped without calling the core;
// everything above it is applied, with its log index.
func TestApplySkipsUpdatesTheCoreAlreadyApplied(t *testing.T) {
	core := &recordingCore{}
	a := &appCoreAdapter{
		core:         core,
		appliedFloor: 5,
		commandCodec: &replication.ProtoCommandCodec{},
	}

	for index := uint64(3); index <= 5; index++ {
		require.IsType(t, &replayedUpdate{}, a.Apply(index, updateCommand(t, "x")), "index %d", index)
	}
	require.Empty(t, core.updates, "the core must not see replayed updates")

	for index := uint64(6); index <= 8; index++ {
		res, ok := a.Apply(index, updateCommand(t, "x")).(*appliedUpdateResult)
		require.True(t, ok, "index %d must be applied", index)
		require.EqualValues(t, index, res.index)
	}
	require.Equal(t, []uint64{6, 7, 8}, core.updates)
}

// A core that reports no applied index (in-memory) sees every update.
func TestApplyWithoutAppliedIndexAppliesEverything(t *testing.T) {
	core := &recordingCore{}
	a := &appCoreAdapter{core: core, commandCodec: &replication.ProtoCommandCodec{}}

	for index := uint64(1); index <= 3; index++ {
		require.IsType(t, &appliedUpdateResult{}, a.Apply(index, updateCommand(t, "x")))
	}
	require.Equal(t, []uint64{1, 2, 3}, core.updates)
}

// Only updates are filtered by the applied index: framework commands carry no
// core state and keep their normal handling.
func TestApplyAppliedIndexDoesNotFilterFrameworkCommands(t *testing.T) {
	core := &recordingCore{}
	a := &appCoreAdapter{core: core, appliedFloor: 10, commandCodec: &replication.ProtoCommandCodec{}}

	noop := encodeCommand(t, &replicationpb.MonsteraCommand{Type: replicationpb.CommandType_COMMAND_TYPE_NOOP})
	require.IsType(t, &UpdateResponse{}, a.Apply(4, noop))
	require.Empty(t, core.updates)
}

// newReplica reads the core's applied index before the Raft instance exists,
// and refuses an index that cannot be trusted.
func TestNewReplicaAppliedIndexValidation(t *testing.T) {
	newStore := func(t *testing.T) *store.BadgerStore {
		s, err := store.NewBadgerInMemoryStore()
		require.NoError(t, err)
		t.Cleanup(s.Close)
		return s
	}
	create := func(t *testing.T, core ApplicationCore, restoreOnStart bool) error {
		_, err := newReplica(t.TempDir(), "app", "s1", "r1", "n1", core, nil, newStore(t), restoreOnStart, 0, 0,
			CoreLogPolicy{}, nil, nil, "Core", &cluster.Shard{Id: "s1"}, nil)
		return err
	}

	t.Run("a failing AppliedIndex fails replica creation", func(t *testing.T) {
		err := create(t, &recordingCore{appliedIndexErr: errors.New("disk on fire")}, false)
		require.ErrorContains(t, err, "applied index")
		require.ErrorContains(t, err, "disk on fire")
	})

	t.Run("a core restored from the snapshot must not report an applied index", func(t *testing.T) {
		err := create(t, &recordingCore{appliedIndex: 7}, true)
		require.ErrorContains(t, err, "AppliedIndex must be 0")
	})
}

func cutoffCommand(t *testing.T, parentShardId string) []byte {
	t.Helper()
	payload, err := (&replicationpb.Cutoff{ParentShardId: parentShardId, ChildShardIds: []string{"c1", "c2"}}).MarshalVT()
	require.NoError(t, err)
	return encodeCommand(t, &replicationpb.MonsteraCommand{
		Type:    replicationpb.CommandType_COMMAND_TYPE_CUTOFF,
		Payload: payload,
	})
}

// frozenAdapter returns an adapter for shard "p" that restarted already frozen
// at cutoff (the marker is durable, so it is in force from the first apply),
// over a core that reports the given applied index.
func frozenAdapter(t *testing.T, core ApplicationCore, appliedFloor, cutoff uint64) (*appCoreAdapter, *raft.CutoffMarker) {
	t.Helper()
	s, err := store.NewBadgerInMemoryStore()
	require.NoError(t, err)
	t.Cleanup(s.Close)

	marker := raft.NewCutoffMarker(s, "p_r1")
	require.NoError(t, marker.Set(cutoff))
	a := &appCoreAdapter{
		core:         core,
		appliedFloor: appliedFloor,
		commandCodec: &replication.ProtoCommandCodec{},
		cutoffMarker: marker,
		shardId:      "p",
	}
	a.frozen.Store(cutoff)
	return a, marker
}

// A frozen shard rejects only what was committed after its cutoff. After a
// restart the freeze is in force from the first apply, while Raft replays the
// log up to the cutoff into a core that may be behind it (a persisted core
// that came back at an older state after a power loss): those entries go
// through the normal path and the applied-index filter, not into a rejection
// that would lose them for good.
func TestApplyFrozenReplicaTakesEntriesUpToTheCutoff(t *testing.T) {
	core := &recordingCore{}
	a, _ := frozenAdapter(t, core, 5, 10)

	for index := uint64(3); index <= 5; index++ {
		require.IsType(t, &replayedUpdate{}, a.Apply(index, updateCommand(t, "x")), "index %d", index)
	}
	for index := uint64(6); index <= 10; index++ {
		res, ok := a.Apply(index, updateCommand(t, "x")).(*appliedUpdateResult)
		require.True(t, ok, "index %d is at or before the cutoff and above the floor: it must be applied", index)
		require.EqualValues(t, index, res.index)
	}
	for index := uint64(11); index <= 12; index++ {
		require.IsType(t, &splitRejection{}, a.Apply(index, updateCommand(t, "x")), "index %d", index)
	}
	require.Equal(t, []uint64{6, 7, 8, 9, 10}, core.updates, "the core must see nothing after the cutoff")
}

// An in-memory core is rebuilt from the latest snapshot and the log tail, so a
// frozen one takes every replayed entry up to the cutoff.
func TestApplyFrozenReplicaWithoutAppliedIndexRebuildsUpToTheCutoff(t *testing.T) {
	core := &recordingCore{}
	a, _ := frozenAdapter(t, core, 0, 4)

	for index := uint64(1); index <= 4; index++ {
		require.IsType(t, &appliedUpdateResult{}, a.Apply(index, updateCommand(t, "x")), "index %d", index)
	}
	require.IsType(t, &splitRejection{}, a.Apply(5, updateCommand(t, "x")))
	require.Equal(t, []uint64{1, 2, 3, 4}, core.updates)
}

// The CUTOFF entry itself is replayed like any other entry at or before the
// cutoff, and a CUTOFF after it only reports the original cutoff index.
func TestApplyFrozenReplicaCutoffCommands(t *testing.T) {
	core := &recordingCore{}
	a, marker := frozenAdapter(t, core, 0, 10)

	require.Equal(t, &cutoffResult{index: 10}, a.Apply(10, cutoffCommand(t, "p")), "replay of the CUTOFF entry")
	require.EqualValues(t, 10, a.frozen.Load())

	require.Equal(t, &cutoffResult{index: 10}, a.Apply(12, cutoffCommand(t, "p")), "a repeated CUTOFF")
	require.EqualValues(t, 10, a.frozen.Load())
	got, err := marker.Get()
	require.NoError(t, err)
	require.EqualValues(t, 10, got, "a repeated CUTOFF must not move the cutoff")

	noop := encodeCommand(t, &replicationpb.MonsteraCommand{Type: replicationpb.CommandType_COMMAND_TYPE_NOOP})
	require.IsType(t, &UpdateResponse{}, a.Apply(11, noop))
	require.Empty(t, core.updates)
}
