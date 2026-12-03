package testcore

import (
	"encoding/binary"
	"errors"

	"github.com/evrblk/monstera/store"
)

// appliedIndexKey is where a persisted test core records its applied index in
// its Badger store. The leading "a/" keeps it clear of the "x/<shard>/" rows of
// ExclusivePlaygroundCore; SharedPlaygroundCore skips it by key length.
func appliedIndexKey(shardId string) []byte {
	return []byte("a/" + shardId)
}

func encodeIndex(index uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, index)
	return b
}

// readAppliedIndex returns the index recorded under key, or 0 if none.
func readAppliedIndex(s *store.BadgerStore, key []byte) (uint64, error) {
	txn := s.View()
	defer txn.Discard()

	v, err := txn.Get(key)
	if errors.Is(err, store.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(v), nil
}

// writeWithAppliedIndex sets row=value and records index under appliedKey in
// one transaction, so a crash leaves both or neither.
func writeWithAppliedIndex(s *store.BadgerStore, appliedKey []byte, index uint64, row, value []byte) error {
	txn := s.Update()
	defer txn.Discard()

	if err := txn.Set(row, value); err != nil {
		return err
	}
	if err := txn.Set(appliedKey, encodeIndex(index)); err != nil {
		return err
	}
	return txn.Commit()
}
