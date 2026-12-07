package raft

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/evrblk/monstera/store"
)

// badgerManifestFile is the file every Badger directory contains. Its presence
// is how Stores tells a Badger directory from any other one.
const badgerManifestFile = "MANIFEST"

// Stores owns the Badger stores that hold the Raft log and stable state of the
// replicas hosted on a node. It is laid out in one of two ways:
//
//   - Shared: a single Badger store at dir serves every replica. Replicas are
//     isolated by key prefix (see HraftBadgerStore).
//   - Per replica: each replica gets its own Badger store at dir/<replicaId>,
//     opened on first use and closed when the replica's data is dropped or
//     Stores is closed.
//
// The two layouts are not interchangeable on disk: OpenStores refuses a dir
// that holds the other one, since a replica would otherwise silently start with
// an empty log.
//
// All methods are safe for concurrent use.
type Stores struct {
	dir        string
	perReplica bool
	inMemory   bool

	mu     sync.Mutex
	closed bool
	// shared is the single store of the shared layout, opened eagerly.
	shared *store.BadgerStore
	// replicas holds the stores opened so far in the per-replica layout.
	replicas map[string]*store.BadgerStore
}

// OpenStores prepares the Raft stores of a node rooted at dir. The shared layout
// opens its store right away; the per-replica layout opens a store the first
// time a replica asks for one. With inMemory set nothing touches the disk and
// all data is lost on Close.
func OpenStores(dir string, perReplica bool, inMemory bool) (*Stores, error) {
	s := &Stores{
		dir:        dir,
		perReplica: perReplica,
		inMemory:   inMemory,
		replicas:   make(map[string]*store.BadgerStore),
	}

	if perReplica {
		if !inMemory {
			if err := requireNoSharedStore(dir); err != nil {
				return nil, err
			}
		}
		return s, nil
	}

	if !inMemory {
		if err := requireNoReplicaStores(dir); err != nil {
			return nil, err
		}
	}
	shared, err := s.open(dir)
	if err != nil {
		return nil, err
	}
	s.shared = shared
	return s, nil
}

// ForReplica returns the store holding the replica's Raft state, opening it if
// needed. Repeated calls for the same replica return the same store, so a dormant
// replica's seeder and the Raft that later promotes it see the same data. The
// store stays owned by Stores: callers must not close it.
func (s *Stores) ForReplica(replicaId string) (*store.BadgerStore, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, fmt.Errorf("raft stores are closed")
	}
	if !s.perReplica {
		return s.shared, nil
	}
	if rs, ok := s.replicas[replicaId]; ok {
		return rs, nil
	}

	rs, err := s.open(filepath.Join(s.dir, replicaId))
	if err != nil {
		return nil, fmt.Errorf("opening raft store of replica %s: %w", replicaId, err)
	}
	s.replicas[replicaId] = rs
	return rs, nil
}

// Drop deletes the Raft state of a replica that is being removed. The replica's
// Raft must already be shut down.
//
// In the shared layout it deletes the replica's key prefix as ordinary write
// traffic (DeletePrefix, not DropPrefix, which would block the Raft log writes of
// every other replica on the node). In the per-replica layout it closes the
// replica's store and removes its directory.
func (s *Stores) Drop(replicaId string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return fmt.Errorf("raft stores are closed")
	}
	if !s.perReplica {
		return s.shared.DeletePrefix([]byte(replicaId))
	}

	if rs, ok := s.replicas[replicaId]; ok {
		rs.Close()
		delete(s.replicas, replicaId)
	}
	if s.inMemory {
		return nil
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

	if s.shared != nil {
		s.shared.Close()
	}
	for id, rs := range s.replicas {
		rs.Close()
		delete(s.replicas, id)
	}
}

// open opens one Badger store at dir. Raft state must survive power loss, so
// on-disk stores sync their writes.
func (s *Stores) open(dir string) (*store.BadgerStore, error) {
	if s.inMemory {
		return store.NewBadgerInMemoryStore()
	}
	return store.NewBadgerStore(store.DefaultOptions(dir).WithSyncWrites(true))
}

// isBadgerDir reports whether dir holds a Badger database.
func isBadgerDir(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, badgerManifestFile))
	return err == nil
}

// requireNoSharedStore fails if dir holds a shared store, which the per-replica
// layout would ignore.
func requireNoSharedStore(dir string) error {
	if isBadgerDir(dir) {
		return fmt.Errorf("raft store dir %s holds a shared raft store, but per-replica raft stores are configured; "+
			"the two layouts are not interchangeable, so a replica would start with an empty log", dir)
	}
	return nil
}

// requireNoReplicaStores fails if dir holds per-replica stores, which the shared
// layout would ignore.
func requireNoReplicaStores(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, e := range entries {
		if e.IsDir() && isBadgerDir(filepath.Join(dir, e.Name())) {
			return fmt.Errorf("raft store dir %s holds per-replica raft stores (%s), but a shared raft store is configured; "+
				"the two layouts are not interchangeable, so replicas would start with an empty log", dir, e.Name())
		}
	}
	return nil
}
