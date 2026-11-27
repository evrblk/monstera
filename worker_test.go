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
