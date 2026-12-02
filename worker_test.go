package monstera

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/internal/shardworker"
)

// The public worker contract is re-exported from the package that implements the
// machinery. A worker author matches errors and causes against the monstera
// names, while the supervisor produces the internal ones, so they must be the
// same values and the same type.
func TestWorkerContractIsTheMachinerys(t *testing.T) {
	require.ErrorIs(t, ErrWorkerHalted, shardworker.ErrWorkerHalted)
	require.ErrorIs(t, ErrNotLeader, shardworker.ErrNotLeader)
	require.ErrorIs(t, ErrReplicaFatal, shardworker.ErrReplicaFatal)
	require.ErrorIs(t, ErrWorkerReadOnly, shardworker.ErrWorkerReadOnly)
	require.ErrorIs(t, errShardFrozen, shardworker.ErrShardFrozen)

	// A context cancelled with the machinery's cause is read back through the
	// public type.
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(shardworker.StopTermChanged)
	cause, ok := context.Cause(ctx).(StopCause)
	require.True(t, ok, "the cause must be a monstera.StopCause")
	require.Equal(t, StopTermChanged, cause)
	require.Equal(t, "term_changed", cause.Error())
}

// A worker factory written against the public types is converted for the
// machinery without losing a missing factory, which validation must still report.
func TestWorkerSpecConversion(t *testing.T) {
	specs := []ShardWorkerSpec{
		{Name: "ok", New: func(WorkerHost) ShardWorker { return nil }},
		{Name: "missing"},
	}
	converted := workerSpecs(specs)
	require.Len(t, converted, 2)
	require.NotNil(t, converted[0].New)
	require.Nil(t, converted[1].New)
	require.Error(t, shardworker.ValidateSpecs(converted))
	require.NoError(t, shardworker.ValidateSpecs(converted[:1]))
}

// A worker's placement survives the conversion, the zero value is the leader
// placement, and a value nobody defined is rejected by validation instead of
// running as one of the known placements.
func TestWorkerPlacementConversion(t *testing.T) {
	factory := func(WorkerHost) ShardWorker { return nil }
	converted := workerSpecs([]ShardWorkerSpec{
		{Name: "default", New: factory},
		{Name: "leader", Placement: PlacementLeader, New: factory},
		{Name: "everywhere", Placement: PlacementEveryReplica, New: factory},
	})
	require.Equal(t, shardworker.PlacementLeader, converted[0].Placement)
	require.Equal(t, shardworker.PlacementLeader, converted[1].Placement)
	require.Equal(t, shardworker.PlacementEveryReplica, converted[2].Placement)
	require.NoError(t, shardworker.ValidateSpecs(converted))

	bad := workerSpecs([]ShardWorkerSpec{{Name: "bad", Placement: WorkerPlacement(42), New: factory}})
	require.Error(t, shardworker.ValidateSpecs(bad))
}

// Worker names are unique per core across both placements.
func TestWorkerNamesAreUniqueAcrossPlacements(t *testing.T) {
	factory := func(WorkerHost) ShardWorker { return nil }
	err := shardworker.ValidateSpecs(workerSpecs([]ShardWorkerSpec{
		{Name: "same", Placement: PlacementLeader, New: factory},
		{Name: "same", Placement: PlacementEveryReplica, New: factory},
	}))
	require.Error(t, err)
}

// A worker is on the leader unless an option says otherwise, and the last option
// wins.
func TestWorkerOptions(t *testing.T) {
	require.Equal(t, PlacementLeader, ApplyWorkerOptions().Placement)
	require.Equal(t, PlacementLeader, ApplyWorkerOptions(OnLeader()).Placement)
	require.Equal(t, PlacementEveryReplica, ApplyWorkerOptions(OnEveryReplica()).Placement)
	require.Equal(t, PlacementLeader, ApplyWorkerOptions(OnEveryReplica(), OnLeader()).Placement)
	require.Equal(t, PlacementEveryReplica, ApplyWorkerOptions(OnLeader(), OnEveryReplica()).Placement)
}
