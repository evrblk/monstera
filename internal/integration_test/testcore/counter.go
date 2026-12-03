package testcore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
)

// CounterCore is a CoreTypePersistedExclusive core with a single durable
// counter whose update is deliberately NOT idempotent: every Update adds one.
// Applying an entry twice is therefore visible as a wrong count, which the
// blind-put playground cores cannot show. Tests use it to prove that a restart
// never applies an already-applied update again.
//
// The counter and the applied index are written in one transaction.
type CounterCore struct {
	store      *store.BadgerStore
	counterKey []byte
	appliedKey []byte
}

var _ monstera.ApplicationCore = &CounterCore{}

// NewCounterCore creates a counter core keeping its state in s under keys
// derived from replicaId. The store is owned by the caller.
func NewCounterCore(s *store.BadgerStore, replicaId string) *CounterCore {
	return &CounterCore{
		store:      s,
		counterKey: []byte("c/" + replicaId),
		appliedKey: appliedIndexKey(replicaId),
	}
}

// CounterDescriptors registers the "Core" application backed by CounterCore
// (CoreTypePersistedExclusive) over the given node-wide store, which the caller
// owns.
func CounterDescriptors(s *store.BadgerStore) monstera.ApplicationCoreDescriptors {
	return monstera.ApplicationCoreDescriptors{
		"Core": {
			CoreType: monstera.CoreTypePersistedExclusive,
			CoreFactoryFunc: func(shard *cluster.Shard, replica *cluster.Replica) monstera.ApplicationCore {
				return NewCounterCore(s, replica.Id)
			},
		},
	}
}

func (c *CounterCore) get(txn *store.Txn) (uint64, error) {
	v, err := txn.Get(c.counterKey)
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(v), nil
}

// Read returns the counter as 8 big-endian bytes.
func (c *CounterCore) Read(req []byte, log *slog.Logger) (*monstera.ReadResponse, error) {
	txn := c.store.View()
	defer txn.Discard()

	n, err := c.get(txn)
	if err != nil {
		return nil, err
	}
	return &monstera.ReadResponse{Data: encodeIndex(n)}, nil
}

// Update adds one to the counter and returns the new value as 8 big-endian
// bytes.
func (c *CounterCore) Update(index uint64, req []byte, log *slog.Logger) (*monstera.UpdateResponse, error) {
	txn := c.store.Update()
	defer txn.Discard()

	n, err := c.get(txn)
	if err != nil {
		return nil, err
	}
	n++
	if err := txn.Set(c.counterKey, encodeIndex(n)); err != nil {
		return nil, err
	}
	if err := txn.Set(c.appliedKey, encodeIndex(index)); err != nil {
		return nil, err
	}
	if err := txn.Commit(); err != nil {
		return nil, err
	}
	return &monstera.UpdateResponse{Data: encodeIndex(n)}, nil
}

func (c *CounterCore) AppliedIndex() (uint64, error) {
	return readAppliedIndex(c.store, c.appliedKey)
}

type counterSnapshot struct {
	value uint64
	sync  func() error
}

// Write makes the counter durable before the snapshot counts as written (see
// monstera.ApplicationCore.Snapshot).
func (s counterSnapshot) Write(w io.Writer) error {
	if err := s.sync(); err != nil {
		return err
	}
	_, err := w.Write(encodeIndex(s.value))
	return err
}

func (counterSnapshot) Release() {}

func (c *CounterCore) Snapshot() monstera.ApplicationCoreSnapshot {
	txn := c.store.View()
	defer txn.Discard()

	n, err := c.get(txn)
	if err != nil {
		panic(fmt.Sprintf("reading counter for snapshot: %v", err))
	}
	return counterSnapshot{value: n, sync: c.store.Sync}
}

func (c *CounterCore) Restore(readers ...io.ReadCloser) error {
	var total uint64
	for _, r := range readers {
		b, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			return err
		}
		if len(b) != 8 {
			return fmt.Errorf("counter snapshot is %d bytes, want 8", len(b))
		}
		total += binary.BigEndian.Uint64(b)
	}

	txn := c.store.Update()
	defer txn.Discard()
	if err := txn.Set(c.counterKey, encodeIndex(total)); err != nil {
		return err
	}
	if err := txn.Commit(); err != nil {
		return err
	}
	// The restored state must be on disk by the time Restore returns (see
	// monstera.ApplicationCore.Restore).
	return c.store.Sync()
}

func (c *CounterCore) Close() {}

// DecodeCounter decodes the 8-byte counter returned by Read and Update.
func DecodeCounter(data []byte) uint64 {
	return binary.BigEndian.Uint64(data)
}
