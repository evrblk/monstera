package raft

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/store"
)

// putKey writes one key through the store's update transaction.
func putKey(t *testing.T, s *store.BadgerStore, key string) {
	t.Helper()
	txn := s.Update()
	defer txn.Discard()
	require.NoError(t, txn.Set([]byte(key), []byte("v")))
	require.NoError(t, txn.Commit())
}

// hasKey reports whether the store holds key.
func hasKey(t *testing.T, s *store.BadgerStore, key string) bool {
	t.Helper()
	txn := s.View()
	defer txn.Discard()
	_, err := txn.Get([]byte(key))
	if errors.Is(err, store.ErrNotFound) {
		return false
	}
	require.NoError(t, err)
	return true
}

func TestStoresSharedHandsOutOneStore(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft")
	stores, err := OpenStores(dir, false, false)
	require.NoError(t, err)
	t.Cleanup(stores.Close)

	// The shared store is opened eagerly, in dir itself.
	require.FileExists(t, filepath.Join(dir, badgerManifestFile))

	a, err := stores.ForReplica("r1")
	require.NoError(t, err)
	b, err := stores.ForReplica("r2")
	require.NoError(t, err)
	require.Same(t, a, b)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		require.False(t, e.IsDir(), "shared layout must not create per-replica dirs, found %s", e.Name())
	}
}

func TestStoresSharedDropDeletesOnlyThePrefix(t *testing.T) {
	stores, err := OpenStores("", false, true)
	require.NoError(t, err)
	t.Cleanup(stores.Close)

	s, err := stores.ForReplica("r1")
	require.NoError(t, err)
	putKey(t, s, "r1/key")
	putKey(t, s, "r2/key")

	require.NoError(t, stores.Drop("r1"))

	require.False(t, hasKey(t, s, "r1/key"))
	require.True(t, hasKey(t, s, "r2/key"))
}

func TestStoresPerReplicaOpensStoreNamedAfterReplica(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft")
	stores, err := OpenStores(dir, true, false)
	require.NoError(t, err)
	t.Cleanup(stores.Close)

	// Nothing is opened until a replica asks.
	_, err = os.Stat(dir)
	require.True(t, os.IsNotExist(err))

	a, err := stores.ForReplica("r1")
	require.NoError(t, err)
	b, err := stores.ForReplica("r2")
	require.NoError(t, err)
	require.NotSame(t, a, b)

	require.FileExists(t, filepath.Join(dir, "r1", badgerManifestFile))
	require.FileExists(t, filepath.Join(dir, "r2", badgerManifestFile))
	require.NoFileExists(t, filepath.Join(dir, badgerManifestFile))

	// The same replica always gets the same store: a dormant replica's seeder and
	// the Raft that promotes it must not open the directory twice.
	again, err := stores.ForReplica("r1")
	require.NoError(t, err)
	require.Same(t, a, again)

	// Replicas do not see each other's data.
	putKey(t, a, "key")
	require.True(t, hasKey(t, a, "key"))
	require.False(t, hasKey(t, b, "key"))
}

func TestStoresPerReplicaDropRemovesStoreDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft")
	stores, err := OpenStores(dir, true, false)
	require.NoError(t, err)
	t.Cleanup(stores.Close)

	_, err = stores.ForReplica("r1")
	require.NoError(t, err)
	keep, err := stores.ForReplica("r2")
	require.NoError(t, err)
	putKey(t, keep, "key")

	require.NoError(t, stores.Drop("r1"))

	require.NoDirExists(t, filepath.Join(dir, "r1"))
	require.DirExists(t, filepath.Join(dir, "r2"))
	require.True(t, hasKey(t, keep, "key"))

	// A dropped replica id that comes back opens a fresh store.
	fresh, err := stores.ForReplica("r1")
	require.NoError(t, err)
	require.False(t, hasKey(t, fresh, "key"))
}

func TestStoresPerReplicaDropOfUnopenedReplica(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft")
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "r1"), 0o755))

	stores, err := OpenStores(dir, true, false)
	require.NoError(t, err)
	t.Cleanup(stores.Close)

	require.NoError(t, stores.Drop("r1"))
	require.NoDirExists(t, filepath.Join(dir, "r1"))
	// Dropping what was never there is fine.
	require.NoError(t, stores.Drop("r1"))
}

func TestStoresPerReplicaInMemory(t *testing.T) {
	stores, err := OpenStores(filepath.Join(t.TempDir(), "raft"), true, true)
	require.NoError(t, err)
	t.Cleanup(stores.Close)

	a, err := stores.ForReplica("r1")
	require.NoError(t, err)
	b, err := stores.ForReplica("r2")
	require.NoError(t, err)
	require.NotSame(t, a, b)

	putKey(t, a, "key")
	require.False(t, hasKey(t, b, "key"))
	require.NoError(t, stores.Drop("r1"))
}

func TestStoresPersistAcrossReopen(t *testing.T) {
	for _, perReplica := range []bool{false, true} {
		name := "shared"
		if perReplica {
			name = "per replica"
		}
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "raft")

			stores, err := OpenStores(dir, perReplica, false)
			require.NoError(t, err)
			s, err := stores.ForReplica("r1")
			require.NoError(t, err)
			putKey(t, s, "r1/key")
			stores.Close()

			stores, err = OpenStores(dir, perReplica, false)
			require.NoError(t, err)
			t.Cleanup(stores.Close)
			s, err = stores.ForReplica("r1")
			require.NoError(t, err)
			require.True(t, hasKey(t, s, "r1/key"))
		})
	}
}

// A node that changes layout over existing data must fail loudly: its replicas
// would otherwise come up with empty logs.
func TestStoresRefuseOtherLayout(t *testing.T) {
	t.Run("per replica over shared", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "raft")
		shared, err := OpenStores(dir, false, false)
		require.NoError(t, err)
		shared.Close()

		_, err = OpenStores(dir, true, false)
		require.ErrorContains(t, err, "shared raft store")
	})

	t.Run("shared over per replica", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "raft")
		perReplica, err := OpenStores(dir, true, false)
		require.NoError(t, err)
		_, err = perReplica.ForReplica("r1")
		require.NoError(t, err)
		perReplica.Close()

		_, err = OpenStores(dir, false, false)
		require.ErrorContains(t, err, "per-replica raft stores")
	})

	t.Run("shared over a dir with unrelated subdirectories", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "raft")
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "lost+found"), 0o755))

		shared, err := OpenStores(dir, false, false)
		require.NoError(t, err)
		shared.Close()
	})
}

func TestStoresClose(t *testing.T) {
	stores, err := OpenStores(filepath.Join(t.TempDir(), "raft"), true, false)
	require.NoError(t, err)
	_, err = stores.ForReplica("r1")
	require.NoError(t, err)

	stores.Close()
	stores.Close() // idempotent

	_, err = stores.ForReplica("r1")
	require.Error(t, err)
	require.Error(t, stores.Drop("r1"))
}
