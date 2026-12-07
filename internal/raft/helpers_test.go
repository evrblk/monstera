package raft

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// testStores returns in-memory Stores, closed when the test ends.
func testStores(t testing.TB) *Stores {
	t.Helper()
	stores, err := OpenStores("", StoreInMemory)
	require.NoError(t, err)
	t.Cleanup(stores.Close)
	return stores
}

// replica returns the store of a replica, failing the test on error.
func (s *Stores) replica(t testing.TB, replicaId string) ReplicaStore {
	t.Helper()
	rs, err := s.ForReplica(replicaId)
	require.NoError(t, err)
	return rs
}

// forEachStoreType runs a test body once for every type of Raft store a node can
// have.
func forEachStoreType(t *testing.T, body func(t *testing.T, stores *Stores)) {
	t.Helper()
	for _, kind := range allStoreTypes {
		t.Run(kind.String(), func(t *testing.T) {
			stores, err := OpenStores(filepath.Join(t.TempDir(), "raft"), kind)
			require.NoError(t, err)
			t.Cleanup(stores.Close)
			body(t, stores)
		})
	}
}
