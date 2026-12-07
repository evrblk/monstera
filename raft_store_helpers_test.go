package monstera

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/internal/raft"
)

// newTestReplicaStore returns the in-memory Raft store of one replica, closed
// when the test ends.
func newTestReplicaStore(t *testing.T, replicaId string) raft.ReplicaStore {
	t.Helper()
	stores, err := raft.OpenStores("", raft.StoreInMemory)
	require.NoError(t, err)
	t.Cleanup(stores.Close)
	rs, err := stores.ForReplica(replicaId)
	require.NoError(t, err)
	return rs
}
