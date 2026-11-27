package grpc

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/transport"
	"github.com/evrblk/monstera/transport/grpc/monsterapb"
)

// TestReplicaStateWorkersRoundTrip checks that the observed state of a
// replica's shard workers survives the wire encoding in both directions.
func TestReplicaStateWorkersRoundTrip(t *testing.T) {
	since := time.Unix(1_700_000_000, 123)
	in := []*transport.ReplicaState{
		{
			ReplicaId: "r1",
			RaftState: transport.RaftStateLeader,
			Workers: []transport.WorkerState{
				{Name: "cron", Running: true, Since: since, Restarts: 2, ConsecutiveFailures: 3, LastError: "boom"},
				{Name: "gc", Disabled: true, Blocked: true, LeakedInstances: 3},
			},
		},
		{ReplicaId: "r2", RaftState: transport.RaftStateFollower},
	}

	out, err := decodeReplicaStates(&monsterapb.ListReplicaStatesResponse{ReplicaStates: encodeReplicaStates(in)})
	require.NoError(t, err)
	require.Len(t, out, 2)

	require.Len(t, out[0].Workers, 2)
	require.Equal(t, "cron", out[0].Workers[0].Name)
	require.True(t, out[0].Workers[0].Running)
	require.True(t, since.Equal(out[0].Workers[0].Since))
	require.Equal(t, 2, out[0].Workers[0].Restarts)
	require.Equal(t, 3, out[0].Workers[0].ConsecutiveFailures)
	require.Equal(t, "boom", out[0].Workers[0].LastError)
	require.Equal(t, "gc", out[0].Workers[1].Name)
	require.True(t, out[0].Workers[1].Disabled)
	require.True(t, out[0].Workers[1].Blocked)
	require.Equal(t, 3, out[0].Workers[1].LeakedInstances)
	require.True(t, out[0].Workers[1].Since.IsZero(), "an unset time stays unset")

	require.Empty(t, out[1].Workers)
}
