package raft

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/hashicorp/go-hclog"
	hraft "github.com/hashicorp/raft"
	wal "github.com/hashicorp/raft-wal"
	"github.com/hashicorp/raft-wal/metadb"
	"github.com/hashicorp/raft-wal/segment"

	"github.com/evrblk/monstera/store"
)

// StoreType selects where and how a node keeps the Raft log and stable state of
// its replicas.
type StoreType int

const (
	// StoreBadgerPerNode keeps the Raft state of all replicas of the node in a
	// single Badger store at dir, isolated by key prefix (see HraftBadgerStore). It
	// is the zero value, and so the default.
	StoreBadgerPerNode StoreType = iota

	// StoreBadgerPerReplica gives every replica its own Badger store at
	// dir/<replicaId>, opened on first use and closed when the replica's data is
	// dropped or Stores is closed.
	StoreBadgerPerReplica

	// StoreRaftWal gives every replica its own hashicorp/raft-wal write-ahead log
	// at dir/<replicaId>, opened on first use and closed when the replica's data is
	// dropped or Stores is closed.
	StoreRaftWal

	// StoreInMemory is StoreBadgerPerNode in memory: one Badger store shared by all
	// replicas of the node, isolated by key prefix, that never touches the disk and
	// loses everything when the node stops. For tests and debugging only.
	StoreInMemory
)

func (t StoreType) String() string {
	switch t {
	case StoreBadgerPerNode:
		return "BadgerPerNode"
	case StoreBadgerPerReplica:
		return "BadgerPerReplica"
	case StoreRaftWal:
		return "RaftWal"
	case StoreInMemory:
		return "InMemory"
	default:
		return fmt.Sprintf("StoreType(%d)", int(t))
	}
}

// Valid reports whether t is one of the defined store types.
func (t StoreType) Valid() bool {
	return t >= StoreBadgerPerNode && t <= StoreInMemory
}

const (
	// badgerManifestFile is the file every Badger directory contains. Its presence
	// is how Stores tells a Badger directory from any other one.
	badgerManifestFile = "MANIFEST"

	// walMetaFile is the file every raft-wal directory contains.
	walMetaFile = "wal-meta.db"

	// walSegmentSize is the size of a raft-wal segment file. raft-wal preallocates a
	// whole segment per replica as soon as the replica opens, whatever its log
	// holds, so the library default of 64 MiB would reserve 4.6 GiB of disk on a
	// node with 72 replicas. 4 MiB keeps that to 290 MiB; a segment is sealed and
	// the next one created when it fills, which is a cheap, rare step.
	walSegmentSize = 4 << 20

	// walLogCacheSize is how many of the most recent log entries of a replica are
	// kept in memory in front of its WAL. raft-wal reads an entry with a pread
	// syscall, and hashicorp/raft reads entries for every AppendEntries it builds
	// (the previous entry, and the entries to ship), so without the cache those
	// reads cost ~30% more CPU than Badger's in-memory lookups under load. The
	// cache holds pointers to entries that were just written, so it adds little
	// memory beyond the last few entries.
	walLogCacheSize = 64
)

// ReplicaStore is the durable Raft state of one replica: its log and its stable
// store (current term, vote, and Monstera's own markers). Both fields are what
// hashicorp/raft is handed as is, so optional interfaces it looks for (such as
// MonotonicLogStore) keep working.
type ReplicaStore struct {
	Log    hraft.LogStore
	Stable hraft.StableStore
}

// Stores owns the durable Raft state of the replicas hosted on a node. See
// StoreType for the layouts it supports.
//
// The layouts are not interchangeable on disk: OpenStores refuses a dir that
// holds a layout other than the configured one, since a replica would otherwise
// silently start with an empty log.
//
// All methods are safe for concurrent use.
type Stores struct {
	dir  string
	kind StoreType

	mu     sync.Mutex
	closed bool
	// shared is the single Badger store of StoreBadgerPerNode and StoreInMemory,
	// opened eagerly.
	shared *store.BadgerStore
	// replicas holds the stores handed out so far, by replica id.
	replicas map[string]*openedStore
}

// openedStore is a replica's store together with how to release it.
type openedStore struct {
	store ReplicaStore
	// close releases what the store holds open. Nil when there is nothing
	// replica-specific to release (StoreBadgerPerNode).
	close func()
}

// OpenStores prepares the Raft stores of a node rooted at dir. StoreBadgerPerNode
// and StoreInMemory open their one store right away; the per-replica types open a
// store the first time a replica asks for one. StoreInMemory ignores dir.
func OpenStores(dir string, kind StoreType) (*Stores, error) {
	if !kind.Valid() {
		return nil, fmt.Errorf("invalid raft store type %v", kind)
	}

	s := &Stores{
		dir:      dir,
		kind:     kind,
		replicas: make(map[string]*openedStore),
	}

	if kind != StoreInMemory {
		if err := requireOnlyLayout(dir, kind); err != nil {
			return nil, err
		}
	}

	switch kind {
	case StoreBadgerPerNode:
		shared, err := store.NewBadgerStore(store.DefaultOptions(dir).WithSyncWrites(true))
		if err != nil {
			return nil, err
		}
		s.shared = shared
	case StoreInMemory:
		shared, err := store.NewBadgerInMemoryStore()
		if err != nil {
			return nil, err
		}
		s.shared = shared
	}
	return s, nil
}

// ForReplica returns the store holding the replica's Raft state, opening it if
// needed. Repeated calls for the same replica return the same store, so a dormant
// replica's seeder, its cutoff marker and the Raft that later promotes it see the
// same data. The store stays owned by Stores: callers must not close it.
func (s *Stores) ForReplica(replicaId string) (ReplicaStore, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ReplicaStore{}, fmt.Errorf("raft stores are closed")
	}
	if o, ok := s.replicas[replicaId]; ok {
		return o.store, nil
	}

	o, err := s.open(replicaId)
	if err != nil {
		return ReplicaStore{}, fmt.Errorf("opening raft store of replica %s: %w", replicaId, err)
	}
	s.replicas[replicaId] = o
	return o.store, nil
}

// open opens the store of one replica.
func (s *Stores) open(replicaId string) (*openedStore, error) {
	switch s.kind {
	case StoreBadgerPerNode, StoreInMemory:
		h := NewHraftBadgerStore(s.shared, []byte(replicaId), &protoLogCodec{})
		return &openedStore{store: ReplicaStore{Log: h, Stable: h}}, nil

	case StoreBadgerPerReplica:
		bs, err := store.NewBadgerStore(store.DefaultOptions(filepath.Join(s.dir, replicaId)).WithSyncWrites(true))
		if err != nil {
			return nil, err
		}
		h := NewHraftBadgerStore(bs, []byte(replicaId), &protoLogCodec{})
		return &openedStore{store: ReplicaStore{Log: h, Stable: h}, close: bs.Close}, nil

	case StoreRaftWal:
		return s.openWal(replicaId)
	}
	return nil, fmt.Errorf("invalid raft store type %v", s.kind)
}

// openWal opens the raft-wal log of one replica. The WAL syncs every append, as
// Raft requires. Its recent entries are cached in memory (see walLogCacheSize).
func (s *Stores) openWal(replicaId string) (*openedStore, error) {
	dir := filepath.Join(s.dir, replicaId)
	// wal.Open does not create the directory.
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	logger := wal.WithLogger(hclog.New(&hclog.LoggerOptions{
		Name:       replicaId,
		Level:      hclog.Error,
		Output:     os.Stdout,
		JSONFormat: true,
	}))
	vfs, segmentSize := walTestOverrides(dir, walSegmentSize)
	size := wal.WithSegmentSize(segmentSize)

	// The WAL keeps its metadata in a BoltDB file, locked while it is open. When
	// wal.Open fails after it has opened that file (for instance because creating
	// the first segment failed), it returns the error and leaves the file open and
	// locked: the next wal.Open of the same directory then blocks forever waiting
	// for a lock its own process holds. So the metadata store is created here, to be
	// closed if Open fails, which makes a failed open retryable.
	meta := &metadb.BoltMetaDB{}
	metaStore := wal.WithMetaStore(meta)

	var w *wal.WAL
	var err error
	if vfs != nil {
		w, err = wal.Open(dir, logger, size, metaStore, wal.WithSegmentFiler(segment.NewFiler(dir, vfs)))
	} else {
		w, err = wal.Open(dir, logger, size, metaStore)
	}
	if err != nil {
		_ = meta.Close()
		return nil, err
	}
	cached, err := hraft.NewLogCache(walLogCacheSize, w)
	if err != nil {
		_ = w.Close()
		return nil, err
	}
	return &openedStore{
		store: ReplicaStore{Log: cached, Stable: w},
		close: func() { _ = w.Close() },
	}, nil
}

// Drop deletes the Raft state of a replica that is being removed. The replica's
// Raft must already be shut down.
//
// With StoreBadgerPerNode and StoreInMemory it deletes the replica's key prefix as
// ordinary write traffic (DeletePrefix, not DropPrefix, which would block the Raft
// log writes of every other replica on the node). With the per-replica types it
// closes the replica's store and removes its directory.
func (s *Stores) Drop(replicaId string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return fmt.Errorf("raft stores are closed")
	}

	if o, ok := s.replicas[replicaId]; ok {
		if o.close != nil {
			o.close()
		}
		delete(s.replicas, replicaId)
	}

	if s.shared != nil {
		return s.shared.DeletePrefix([]byte(replicaId))
	}
	return os.RemoveAll(filepath.Join(s.dir, replicaId))
}

// Close closes every open store. Calling it again is a no-op.
func (s *Stores) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return
	}
	s.closed = true

	for id, o := range s.replicas {
		if o.close != nil {
			o.close()
		}
		delete(s.replicas, id)
	}
	if s.shared != nil {
		s.shared.Close()
	}
}

// isBadgerDir reports whether dir holds a Badger database.
func isBadgerDir(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, badgerManifestFile))
	return err == nil
}

// isWalDir reports whether dir holds a raft-wal log.
func isWalDir(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, walMetaFile))
	return err == nil
}

// layoutsOnDisk returns, for every store type that has data under dir, one
// example of what was found (the directory), so an error can name it.
func layoutsOnDisk(dir string) (map[StoreType]string, error) {
	found := map[StoreType]string{}
	if isBadgerDir(dir) {
		found[StoreBadgerPerNode] = dir
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return found, nil
		}
		return nil, err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		sub := filepath.Join(dir, e.Name())
		if _, ok := found[StoreBadgerPerReplica]; !ok && isBadgerDir(sub) {
			found[StoreBadgerPerReplica] = sub
		}
		if _, ok := found[StoreRaftWal]; !ok && isWalDir(sub) {
			found[StoreRaftWal] = sub
		}
	}
	return found, nil
}

// requireOnlyLayout fails if dir holds Raft state in any layout but kind, which
// the configured one would ignore: its replicas would start with an empty log.
func requireOnlyLayout(dir string, kind StoreType) error {
	found, err := layoutsOnDisk(dir)
	if err != nil {
		return err
	}

	var others []StoreType
	for t := range found {
		if t != kind {
			others = append(others, t)
		}
	}
	if len(others) == 0 {
		return nil
	}
	sort.Slice(others, func(i, j int) bool { return others[i] < others[j] })

	other := others[0]
	return fmt.Errorf("raft store dir %s holds %v raft state (%s), but %v is configured; "+
		"the layouts are not interchangeable, so a replica would start with an empty log",
		dir, other, found[other], kind)
}
