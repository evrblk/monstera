package raft

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

// durableStoreTypes are the types that keep Raft state on disk.
var durableStoreTypes = []StoreType{StoreBadgerPerNode, StoreBadgerPerReplica, StoreRaftWal}

// allStoreTypes also includes the in-memory type.
var allStoreTypes = append(append([]StoreType{}, durableStoreTypes...), StoreInMemory)

// openStores opens on-disk Stores of the given type under a fresh dir.
func openStores(t *testing.T, kind StoreType) (*Stores, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "raft")
	stores, err := OpenStores(dir, kind)
	require.NoError(t, err)
	t.Cleanup(stores.Close)
	return stores, dir
}

// putKey writes one stable-store key of a replica.
func putKey(t *testing.T, s ReplicaStore, key string) {
	t.Helper()
	require.NoError(t, s.Stable.Set([]byte(key), []byte("v")))
}

// hasKey reports whether the replica's stable store holds key. Badger reports a
// missing key as hashicorp/raft's "not found" error, raft-wal as an empty value.
func hasKey(t *testing.T, s ReplicaStore, key string) bool {
	t.Helper()
	v, err := s.Stable.Get([]byte(key))
	if err != nil {
		require.EqualError(t, err, "not found")
		return false
	}
	return len(v) > 0
}

func makeEntries(from, to uint64) []*hraft.Log {
	var logs []*hraft.Log
	for i := from; i <= to; i++ {
		logs = append(logs, &hraft.Log{Index: i, Term: 1, Type: hraft.LogCommand, Data: []byte{byte(i)}})
	}
	return logs
}

func TestStoreTypeString(t *testing.T) {
	require.Equal(t, "BadgerPerNode", StoreBadgerPerNode.String())
	require.Equal(t, "BadgerPerReplica", StoreBadgerPerReplica.String())
	require.Equal(t, "RaftWal", StoreRaftWal.String())
	require.Equal(t, "InMemory", StoreInMemory.String())
	require.Contains(t, StoreType(9).String(), "9")

	for _, kind := range allStoreTypes {
		require.True(t, kind.Valid(), kind.String())
	}
	require.False(t, StoreType(-1).Valid())
	require.False(t, StoreType(4).Valid())

	// The zero value is the default, and the layout nodes always had.
	require.Equal(t, StoreBadgerPerNode, StoreType(0))
}

func TestStoresRejectInvalidStoreType(t *testing.T) {
	_, err := OpenStores(filepath.Join(t.TempDir(), "raft"), StoreType(7))
	require.ErrorContains(t, err, "invalid raft store type")
}

func TestStoresBadgerPerNode(t *testing.T) {
	stores, dir := openStores(t, StoreBadgerPerNode)

	// The one store is opened eagerly, in dir itself.
	require.FileExists(t, filepath.Join(dir, badgerManifestFile))

	a, err := stores.ForReplica("r1")
	require.NoError(t, err)
	b, err := stores.ForReplica("r2")
	require.NoError(t, err)

	// Replicas are told apart by key prefix, not by directory.
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		require.False(t, e.IsDir(), "BadgerPerNode must not create per-replica dirs, found %s", e.Name())
	}
	putKey(t, a, "key")
	require.True(t, hasKey(t, a, "key"))
	require.False(t, hasKey(t, b, "key"))
}

func TestStoresBadgerPerNodeDropDeletesOnlyThePrefix(t *testing.T) {
	stores := testStores(t)

	r1 := stores.replica(t, "r1")
	r2 := stores.replica(t, "r2")
	putKey(t, r1, "key")
	putKey(t, r2, "key")
	require.NoError(t, r1.Log.StoreLogs(makeEntries(1, 3)))

	require.NoError(t, stores.Drop("r1"))

	fresh := stores.replica(t, "r1")
	require.False(t, hasKey(t, fresh, "key"))
	last, err := fresh.Log.LastIndex()
	require.NoError(t, err)
	require.EqualValues(t, 0, last)
	require.True(t, hasKey(t, r2, "key"))
}

func TestStoresBadgerPerReplica(t *testing.T) {
	stores, dir := openStores(t, StoreBadgerPerReplica)

	// Nothing is opened until a replica asks.
	_, err := os.Stat(dir)
	require.True(t, os.IsNotExist(err))

	a, err := stores.ForReplica("r1")
	require.NoError(t, err)
	b, err := stores.ForReplica("r2")
	require.NoError(t, err)

	require.FileExists(t, filepath.Join(dir, "r1", badgerManifestFile))
	require.FileExists(t, filepath.Join(dir, "r2", badgerManifestFile))
	require.NoFileExists(t, filepath.Join(dir, badgerManifestFile))

	putKey(t, a, "key")
	require.True(t, hasKey(t, a, "key"))
	require.False(t, hasKey(t, b, "key"))
}

func TestStoresRaftWal(t *testing.T) {
	stores, dir := openStores(t, StoreRaftWal)

	// Nothing is opened until a replica asks.
	_, err := os.Stat(dir)
	require.True(t, os.IsNotExist(err))

	a, err := stores.ForReplica("r1")
	require.NoError(t, err)
	b, err := stores.ForReplica("r2")
	require.NoError(t, err)

	require.FileExists(t, filepath.Join(dir, "r1", walMetaFile))
	require.FileExists(t, filepath.Join(dir, "r2", walMetaFile))
	require.NoFileExists(t, filepath.Join(dir, walMetaFile))

	putKey(t, a, "key")
	require.True(t, hasKey(t, a, "key"))
	require.False(t, hasKey(t, b, "key"))

	// hashicorp/raft must see the log's monotonic property through the cache that
	// fronts the WAL: it changes how it truncates the log after a snapshot restore.
	mono, ok := a.Log.(hraft.MonotonicLogStore)
	require.True(t, ok, "log store %T does not expose MonotonicLogStore", a.Log)
	require.True(t, mono.IsMonotonic())
}

// The segment files of a WAL are preallocated; at the default 64 MiB a node with
// many replicas would reserve gigabytes for empty logs.
func TestStoresRaftWalSegmentsStaySmall(t *testing.T) {
	stores, dir := openStores(t, StoreRaftWal)
	_, err := stores.ForReplica("r1")
	require.NoError(t, err)

	var total int64
	require.NoError(t, filepath.Walk(filepath.Join(dir, "r1"), func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return err
	}))
	require.Less(t, total, int64(2*walSegmentSize), "an empty WAL should hold about one segment")
}

// The same replica always gets the same store: a dormant replica's seeder, its
// cutoff marker and the Raft that promotes it must not open a directory twice
// (a WAL cannot be opened twice).
func TestStoresForReplicaIsStable(t *testing.T) {
	for _, kind := range allStoreTypes {
		t.Run(kind.String(), func(t *testing.T) {
			stores, _ := openStores(t, kind)
			a, err := stores.ForReplica("r1")
			require.NoError(t, err)
			again, err := stores.ForReplica("r1")
			require.NoError(t, err)
			require.True(t, a.Log == again.Log && a.Stable == again.Stable)

			other, err := stores.ForReplica("r2")
			require.NoError(t, err)
			require.False(t, a.Log == other.Log)
		})
	}
}

func TestStoresPerReplicaDropRemovesStoreDir(t *testing.T) {
	for _, kind := range []StoreType{StoreBadgerPerReplica, StoreRaftWal} {
		t.Run(kind.String(), func(t *testing.T) {
			stores, dir := openStores(t, kind)

			_, err := stores.ForReplica("r1")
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
		})
	}
}

func TestStoresPerReplicaDropOfUnopenedReplica(t *testing.T) {
	for _, kind := range []StoreType{StoreBadgerPerReplica, StoreRaftWal} {
		t.Run(kind.String(), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "raft")
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "r1"), 0o755))

			stores, err := OpenStores(dir, kind)
			require.NoError(t, err)
			t.Cleanup(stores.Close)

			require.NoError(t, stores.Drop("r1"))
			require.NoDirExists(t, filepath.Join(dir, "r1"))
			// Dropping what was never there is fine.
			require.NoError(t, stores.Drop("r1"))
		})
	}
}

// StoreInMemory is one Badger shared by all replicas, in memory: nothing on
// disk, replicas told apart by key prefix, and all of it gone when the node stops.
func TestStoresInMemory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft")
	stores, err := OpenStores(dir, StoreInMemory)
	require.NoError(t, err)
	t.Cleanup(stores.Close)

	a, err := stores.ForReplica("r1")
	require.NoError(t, err)
	b, err := stores.ForReplica("r2")
	require.NoError(t, err)
	putKey(t, a, "key")
	putKey(t, b, "key")
	require.NoError(t, a.Log.StoreLogs(makeEntries(1, 3)))

	_, err = os.Stat(dir)
	require.True(t, os.IsNotExist(err), "an in-memory store must not touch the disk")

	// Drop deletes only the replica's own prefix.
	require.NoError(t, stores.Drop("r1"))
	fresh, err := stores.ForReplica("r1")
	require.NoError(t, err)
	require.False(t, hasKey(t, fresh, "key"))
	last, err := fresh.Log.LastIndex()
	require.NoError(t, err)
	require.EqualValues(t, 0, last)
	require.True(t, hasKey(t, b, "key"))

	// Nothing survives the node.
	stores.Close()
	again, err := OpenStores(dir, StoreInMemory)
	require.NoError(t, err)
	t.Cleanup(again.Close)
	reopened, err := again.ForReplica("r2")
	require.NoError(t, err)
	require.False(t, hasKey(t, reopened, "key"))
}

// A directory holding another type's data is no obstacle to an in-memory store:
// it never reads it.
func TestStoresInMemoryIgnoresDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft")
	disk, err := OpenStores(dir, StoreRaftWal)
	require.NoError(t, err)
	_, err = disk.ForReplica("r1")
	require.NoError(t, err)
	disk.Close()

	mem, err := OpenStores(dir, StoreInMemory)
	require.NoError(t, err)
	mem.Close()
}

// Everything a replica wrote (log, stable store) is there after the node
// restarts, in every layout.
func TestStoresPersistAcrossReopen(t *testing.T) {
	for _, kind := range durableStoreTypes {
		t.Run(kind.String(), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "raft")

			stores, err := OpenStores(dir, kind)
			require.NoError(t, err)
			s, err := stores.ForReplica("r1")
			require.NoError(t, err)
			require.NoError(t, s.Log.StoreLogs(makeEntries(1, 5)))
			require.NoError(t, s.Stable.SetUint64([]byte("CurrentTerm"), 7))
			putKey(t, s, "key")
			stores.Close()

			stores, err = OpenStores(dir, kind)
			require.NoError(t, err)
			t.Cleanup(stores.Close)
			s, err = stores.ForReplica("r1")
			require.NoError(t, err)

			first, err := s.Log.FirstIndex()
			require.NoError(t, err)
			last, err := s.Log.LastIndex()
			require.NoError(t, err)
			require.EqualValues(t, 1, first)
			require.EqualValues(t, 5, last)

			var l hraft.Log
			require.NoError(t, s.Log.GetLog(3, &l))
			require.Equal(t, []byte{3}, l.Data)

			term, err := s.Stable.GetUint64([]byte("CurrentTerm"))
			require.NoError(t, err)
			require.EqualValues(t, 7, term)
			require.True(t, hasKey(t, s, "key"))
		})
	}
}

// Whatever the layout, the log store must satisfy what hashicorp/raft and the
// seeder ask of it: ordered reads, prefix truncation (compaction), suffix
// truncation, and deleting everything and starting over at a later index.
func TestStoresLogBehavior(t *testing.T) {
	for _, kind := range allStoreTypes {
		t.Run(kind.String(), func(t *testing.T) {
			stores, _ := openStores(t, kind)
			s, err := stores.ForReplica("r1")
			require.NoError(t, err)

			first, err := s.Log.FirstIndex()
			require.NoError(t, err)
			last, err := s.Log.LastIndex()
			require.NoError(t, err)
			require.EqualValues(t, 0, first)
			require.EqualValues(t, 0, last)
			require.ErrorIs(t, s.Log.GetLog(1, new(hraft.Log)), hraft.ErrLogNotFound)

			require.NoError(t, s.Log.StoreLogs(makeEntries(1, 10)))

			// Compaction: drop a prefix.
			require.NoError(t, s.Log.DeleteRange(1, 4))
			first, _ = s.Log.FirstIndex()
			last, _ = s.Log.LastIndex()
			require.EqualValues(t, 5, first)
			require.EqualValues(t, 10, last)
			// What Monstera reads back (the split tailer) must report a compacted
			// entry as gone in every layout, even where the store itself still
			// holds the bytes.
			_, err = getLogEntry(s.Log, 4)
			require.ErrorIs(t, err, ErrLogEntryNotFound)
			e, err := getLogEntry(s.Log, 5)
			require.NoError(t, err)
			require.Equal(t, []byte{5}, e.Data)
			var l hraft.Log
			require.NoError(t, s.Log.GetLog(5, &l))
			require.Equal(t, []byte{5}, l.Data)

			// Conflict resolution: drop a suffix, then append again over it.
			require.NoError(t, s.Log.DeleteRange(9, 10))
			last, _ = s.Log.LastIndex()
			require.EqualValues(t, 8, last)
			require.NoError(t, s.Log.StoreLogs([]*hraft.Log{{Index: 9, Term: 2, Type: hraft.LogCommand, Data: []byte("new")}}))
			require.NoError(t, s.Log.GetLog(9, &l))
			require.Equal(t, []byte("new"), l.Data)
			require.EqualValues(t, 2, l.Term)
			_, err = getLogEntry(s.Log, 10)
			require.ErrorIs(t, err, ErrLogEntryNotFound)

			// The seeder's ResetLog: delete the whole log, then restart at a later
			// index (a new base snapshot).
			first, _ = s.Log.FirstIndex()
			last, _ = s.Log.LastIndex()
			require.NoError(t, s.Log.DeleteRange(first, last))
			first, _ = s.Log.FirstIndex()
			last, _ = s.Log.LastIndex()
			require.EqualValues(t, 0, first)
			require.EqualValues(t, 0, last)

			require.NoError(t, s.Log.StoreLogs(makeEntries(100, 102)))
			first, _ = s.Log.FirstIndex()
			last, _ = s.Log.LastIndex()
			require.EqualValues(t, 100, first)
			require.EqualValues(t, 102, last)
			require.NoError(t, s.Log.GetLog(101, &l))
			require.Equal(t, []byte{101}, l.Data)
		})
	}
}

// Monstera allows command payloads of a megabyte and more; they must survive a
// WAL whose segments are smaller than one entry.
func TestStoresLogHoldsEntriesLargerThanAWalSegment(t *testing.T) {
	for _, kind := range durableStoreTypes {
		t.Run(kind.String(), func(t *testing.T) {
			stores, _ := openStores(t, kind)
			s, err := stores.ForReplica("r1")
			require.NoError(t, err)

			big := make([]byte, 3*walSegmentSize)
			for i := range big {
				big[i] = byte(i * 7)
			}
			require.NoError(t, s.Log.StoreLogs([]*hraft.Log{
				{Index: 1, Term: 1, Type: hraft.LogCommand, Data: []byte("small")},
				{Index: 2, Term: 1, Type: hraft.LogCommand, Data: big},
				{Index: 3, Term: 1, Type: hraft.LogCommand, Data: []byte("small too")},
			}))
			require.NoError(t, s.Log.StoreLogs(makeEntries(4, 8)))

			// Read through a store that does not have them cached.
			stores.Close()
			reopened, err := OpenStores(filepath.Join(stores.dir), kind)
			require.NoError(t, err)
			t.Cleanup(reopened.Close)
			s, err = reopened.ForReplica("r1")
			require.NoError(t, err)

			var l hraft.Log
			require.NoError(t, s.Log.GetLog(2, &l))
			require.Equal(t, big, l.Data)
			require.NoError(t, s.Log.GetLog(3, &l))
			require.Equal(t, []byte("small too"), l.Data)
			last, _ := s.Log.LastIndex()
			require.EqualValues(t, 8, last)
		})
	}
}

// A node that changes its store type over existing data must fail loudly: its
// replicas would otherwise come up with empty logs.
func TestStoresRefuseOtherLayout(t *testing.T) {
	// populate creates Raft state of the given type under dir.
	populate := func(t *testing.T, dir string, kind StoreType) {
		t.Helper()
		stores, err := OpenStores(dir, kind)
		require.NoError(t, err)
		_, err = stores.ForReplica("r1")
		require.NoError(t, err)
		stores.Close()
	}

	for _, existing := range durableStoreTypes {
		for _, configured := range durableStoreTypes {
			if existing == configured {
				continue
			}
			t.Run(configured.String()+" over "+existing.String(), func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), "raft")
				populate(t, dir, existing)

				_, err := OpenStores(dir, configured)
				require.Error(t, err)
				require.ErrorContains(t, err, "holds "+existing.String())
				require.ErrorContains(t, err, configured.String()+" is configured")
			})
		}
	}

	for _, kind := range durableStoreTypes {
		t.Run("reopening "+kind.String(), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "raft")
			populate(t, dir, kind)

			stores, err := OpenStores(dir, kind)
			require.NoError(t, err)
			stores.Close()
		})

		t.Run(kind.String()+" over a dir with unrelated subdirectories", func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "raft")
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "lost+found"), 0o755))

			stores, err := OpenStores(dir, kind)
			require.NoError(t, err)
			stores.Close()
		})
	}
}

func TestStoresClose(t *testing.T) {
	for _, kind := range allStoreTypes {
		t.Run(kind.String(), func(t *testing.T) {
			stores, err := OpenStores(filepath.Join(t.TempDir(), "raft"), kind)
			require.NoError(t, err)
			_, err = stores.ForReplica("r1")
			require.NoError(t, err)

			stores.Close()
			stores.Close() // idempotent

			_, err = stores.ForReplica("r1")
			require.Error(t, err)
			require.Error(t, stores.Drop("r1"))
		})
	}
}

// A Raft group runs on every layout: elects itself, commits, and applies.
func TestRaftRunsOnEveryStoreType(t *testing.T) {
	for _, kind := range allStoreTypes {
		t.Run(kind.String(), func(t *testing.T) {
			stores, _ := openStores(t, kind)
			core := newKvAppCore()

			r := NewRaft(t.TempDir(), "node_1", "Core", "s1", "r1", core, &nopTransport{}, mustStore(t, stores, "r1"), false, 5*time.Second, 30*time.Second, Timeouts{})
			t.Cleanup(func() { _ = r.Close() })
			require.False(t, r.IsBootstrapped())
			require.NoError(t, r.Bootstrap([]RaftServer{{ReplicaId: "r1", NodeId: "node_1"}}))
			require.True(t, r.IsBootstrapped())

			require.Eventually(t, func() bool { return r.GetRaftState() == Leader }, 15*time.Second, 20*time.Millisecond)
			for i := 0; i < 20; i++ {
				_, err := r.Update([]byte("set k " + strings.Repeat("v", i)))
				require.NoError(t, err)
			}
			require.Equal(t, strings.Repeat("v", 19), core.get("k"))

			e, err := r.GetLogEntry(r.GetRaftStats().LastLogIndex)
			require.NoError(t, err)
			require.NotZero(t, e.Index)
		})
	}
}

func mustStore(t *testing.T, s *Stores, id string) ReplicaStore {
	t.Helper()
	return s.replica(t, id)
}
