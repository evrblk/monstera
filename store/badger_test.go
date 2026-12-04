package store

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBadgerStore_View(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Set up some test data
	txn := store.Update()
	err = txn.Set([]byte("key1"), []byte("value1"))
	require.NoError(t, err)
	err = txn.Set([]byte("key2"), []byte("value2"))
	require.NoError(t, err)
	err = txn.Set([]byte("prefix:key1"), []byte("prefix:value1"))
	require.NoError(t, err)
	err = txn.Set([]byte("prefix:key2"), []byte("prefix:value2"))
	require.NoError(t, err)
	err = txn.Commit()
	require.NoError(t, err)

	// Test View transaction
	viewTxn := store.View()
	defer viewTxn.Discard()

	// Test Get method
	value, err := viewTxn.Get([]byte("key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), value)

	value, err = viewTxn.Get([]byte("key2"))
	require.NoError(t, err)
	require.Equal(t, []byte("value2"), value)

	// Test Get with nonexistent key
	value, err = viewTxn.Get([]byte("nonexistent"))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)
	require.Nil(t, value)

	// Test PrefixExists
	exists, err := viewTxn.PrefixExists([]byte("prefix:"))
	require.NoError(t, err)
	require.True(t, exists)

	exists, err = viewTxn.PrefixExists([]byte("nonexistent:"))
	require.NoError(t, err)
	require.False(t, exists)

	// Test EachPrefix
	var prefixKeys []string
	var prefixValues []string
	err = viewTxn.EachPrefix([]byte("prefix:"), func(key []byte, value []byte) (bool, error) {
		prefixKeys = append(prefixKeys, string(key))
		prefixValues = append(prefixValues, string(value))
		return true, nil
	})
	require.NoError(t, err)
	require.Len(t, prefixKeys, 2)
	require.Contains(t, prefixKeys, "prefix:key1")
	require.Contains(t, prefixKeys, "prefix:key2")
	require.Contains(t, prefixValues, "prefix:value1")
	require.Contains(t, prefixValues, "prefix:value2")

	// Test EachPrefixKeys
	var keysOnly []string
	err = viewTxn.EachPrefixKeys([]byte("prefix:"), func(key []byte) (bool, error) {
		keysOnly = append(keysOnly, string(key))
		return true, nil
	})
	require.NoError(t, err)
	require.Len(t, keysOnly, 2)
	require.Contains(t, keysOnly, "prefix:key1")
	require.Contains(t, keysOnly, "prefix:key2")

	// Test EachRange
	var rangeKeys []string
	var rangeValues []string
	err = viewTxn.EachRange([]byte("key1"), []byte("key3"), false, func(key []byte, value []byte) (bool, error) {
		rangeKeys = append(rangeKeys, string(key))
		rangeValues = append(rangeValues, string(value))
		return true, nil
	})
	require.NoError(t, err)
	require.Len(t, rangeKeys, 2)
	require.Contains(t, rangeKeys, "key1")
	require.Contains(t, rangeKeys, "key2")
	require.Contains(t, rangeValues, "value1")
	require.Contains(t, rangeValues, "value2")
}

func TestBadgerStore_Update(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Test Update transaction
	txn := store.Update()

	// Test Set method
	err = txn.Set([]byte("key1"), []byte("value1"))
	require.NoError(t, err)

	err = txn.Set([]byte("key2"), []byte("value2"))
	require.NoError(t, err)

	// Test Get before commit
	value, err := txn.Get([]byte("key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), value)

	// Test Delete method
	err = txn.Delete([]byte("key2"))
	require.NoError(t, err)

	// Verify key2 is deleted
	_, err = txn.Get([]byte("key2"))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)

	// Test commit
	err = txn.Commit()
	require.NoError(t, err)

	// Verify changes are persisted
	viewTxn := store.View()
	defer viewTxn.Discard()

	value, err = viewTxn.Get([]byte("key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), value)

	_, err = viewTxn.Get([]byte("key2"))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestBadgerStore_UpdateConflict(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Set initial data
	txn1 := store.Update()
	err = txn1.Set([]byte("key1"), []byte("value1"))
	require.NoError(t, err)
	err = txn1.Commit()
	require.NoError(t, err)

	// Start two concurrent transactions
	txn2 := store.Update()
	txn3 := store.Update()

	// Both read the same key
	value, err := txn2.Get([]byte("key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), value)

	value, err = txn3.Get([]byte("key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), value)

	// First transaction commits
	err = txn2.Set([]byte("key1"), []byte("value2"))
	require.NoError(t, err)
	err = txn2.Commit()
	require.NoError(t, err)

	// Second transaction should conflict
	err = txn3.Set([]byte("key1"), []byte("value3"))
	require.NoError(t, err)
	err = txn3.Commit()
	require.Error(t, err)
	require.ErrorIs(t, err, ErrConflict)
}

func TestBadgerStore_BatchUpdate(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Test BatchUpdate
	err = store.BatchUpdate(func(batch *Batch) error {
		err := batch.Set([]byte("batch:key1"), []byte("batch:value1"))
		if err != nil {
			return err
		}

		err = batch.Set([]byte("batch:key2"), []byte("batch:value2"))
		if err != nil {
			return err
		}

		err = batch.Delete([]byte("batch:key3"))
		if err != nil {
			return err
		}

		return nil
	})
	require.NoError(t, err)

	// Verify batch operations were applied
	viewTxn := store.View()
	defer viewTxn.Discard()

	value, err := viewTxn.Get([]byte("batch:key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("batch:value1"), value)

	value, err = viewTxn.Get([]byte("batch:key2"))
	require.NoError(t, err)
	require.Equal(t, []byte("batch:value2"), value)

	// Verify deleted key doesn't exist
	_, err = viewTxn.Get([]byte("batch:key3"))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestBadgerStore_BatchUpdateError(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Test BatchUpdate with error
	err = store.BatchUpdate(func(batch *Batch) error {
		err := batch.Set([]byte("key1"), []byte("value1"))
		if err != nil {
			return err
		}

		// Return an error to test rollback
		return ErrNotFound
	})
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)

	// Verify no changes were applied
	viewTxn := store.View()
	defer viewTxn.Discard()

	value, err := viewTxn.Get([]byte("key1"))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)
	require.Nil(t, value)
}

func TestBadgerStore_DropPrefix(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Set up test data with different prefixes
	txn := store.Update()
	err = txn.Set([]byte("prefix1:key1"), []byte("value1"))
	require.NoError(t, err)
	err = txn.Set([]byte("prefix1:key2"), []byte("value2"))
	require.NoError(t, err)
	err = txn.Set([]byte("prefix2:key1"), []byte("value3"))
	require.NoError(t, err)
	err = txn.Set([]byte("prefix2:key2"), []byte("value4"))
	require.NoError(t, err)
	err = txn.Set([]byte("other:key1"), []byte("value5"))
	require.NoError(t, err)
	err = txn.Commit()
	require.NoError(t, err)

	// Verify all data exists
	viewTxn := store.View()
	defer viewTxn.Discard()

	value, err := viewTxn.Get([]byte("prefix1:key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value1"), value)

	value, err = viewTxn.Get([]byte("prefix2:key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value3"), value)

	value, err = viewTxn.Get([]byte("other:key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value5"), value)

	// Drop prefix1
	err = store.DropPrefix([]byte("prefix1:"))
	require.NoError(t, err)

	// Verify prefix1 keys are deleted
	_, err = viewTxn.Get([]byte("prefix1:key1"))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)

	_, err = viewTxn.Get([]byte("prefix1:key2"))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)

	// Verify prefix2 and other keys still exist
	value, err = viewTxn.Get([]byte("prefix2:key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value3"), value)

	value, err = viewTxn.Get([]byte("other:key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value5"), value)

	// Drop prefix2
	err = store.DropPrefix([]byte("prefix2:"))
	require.NoError(t, err)

	// Verify prefix2 keys are deleted
	_, err = viewTxn.Get([]byte("prefix2:key1"))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)

	_, err = viewTxn.Get([]byte("prefix2:key2"))
	require.Error(t, err)
	require.ErrorIs(t, err, ErrNotFound)

	// Verify other keys still exist
	value, err = viewTxn.Get([]byte("other:key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value5"), value)
}

func TestBadgerStore_EachPrefixEarlyReturn(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Set up test data
	txn := store.Update()
	for i := 1; i <= 10; i++ {
		key := []byte("prefix:key" + string(rune(i+'0')))
		value := []byte("value" + string(rune(i+'0')))
		err := txn.Set(key, value)
		require.NoError(t, err)
	}
	err = txn.Commit()
	require.NoError(t, err)

	// Test EachPrefix with early return
	viewTxn := store.View()
	defer viewTxn.Discard()

	var count int
	err = viewTxn.EachPrefix([]byte("prefix:"), func(key []byte, value []byte) (bool, error) {
		count++
		// Return false after 3 iterations to stop early
		return count < 3, nil
	})
	require.NoError(t, err)
	require.Equal(t, 3, count)
}

func TestBadgerStore_EachRangeWithBounds(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Set up test data
	txn := store.Update()
	keys := []string{"a", "b", "c", "d", "e", "f", "g"}
	for _, key := range keys {
		err := txn.Set([]byte(key), []byte("value"+key))
		require.NoError(t, err)
	}
	err = txn.Commit()
	require.NoError(t, err)

	// Test EachRange with bounds
	viewTxn := store.View()
	defer viewTxn.Discard()

	var rangeKeys []string
	err = viewTxn.EachRange([]byte("b"), []byte("f"), false, func(key []byte, value []byte) (bool, error) {
		rangeKeys = append(rangeKeys, string(key))
		return true, nil
	})
	require.NoError(t, err)
	require.Len(t, rangeKeys, 5)
	require.Equal(t, "b", rangeKeys[0])
	require.Equal(t, "c", rangeKeys[1])
	require.Equal(t, "d", rangeKeys[2])
	require.Equal(t, "e", rangeKeys[3])
	require.Equal(t, "f", rangeKeys[4])
}

func TestBadgerStore_EachRangeNoUpperBound(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Set up test data
	txn := store.Update()
	keys := []string{"a", "b", "c", "d", "e"}
	for _, key := range keys {
		err := txn.Set([]byte(key), []byte("value"+key))
		require.NoError(t, err)
	}
	err = txn.Commit()
	require.NoError(t, err)

	// Test EachRange without upper bound
	viewTxn := store.View()
	defer viewTxn.Discard()

	var rangeKeys []string
	err = viewTxn.EachRange([]byte("c"), nil, false, func(key []byte, value []byte) (bool, error) {
		rangeKeys = append(rangeKeys, string(key))
		return true, nil
	})
	require.NoError(t, err)
	require.Len(t, rangeKeys, 3)
	require.Equal(t, "c", rangeKeys[0])
	require.Equal(t, "d", rangeKeys[1])
	require.Equal(t, "e", rangeKeys[2])
}

func TestBadgerStore_DeleteNonExistent(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	txn := store.Update()
	defer txn.Discard()

	// Delete nonexistent key should not error
	err = txn.Delete([]byte("nonexistent"))
	require.NoError(t, err)

	// Commit should succeed
	err = txn.Commit()
	require.NoError(t, err)
}

func TestNewBadgerStore_DiskBased(t *testing.T) {
	dir := t.TempDir()
	store, err := NewBadgerStore(DefaultOptions(dir))
	require.NoError(t, err)

	// Write and read back to confirm the store works.
	txn := store.Update()
	err = txn.Set([]byte("key"), []byte("value"))
	require.NoError(t, err)
	err = txn.Commit()
	require.NoError(t, err)

	viewTxn := store.View()
	value, err := viewTxn.Get([]byte("key"))
	viewTxn.Discard()
	require.NoError(t, err)
	require.Equal(t, []byte("value"), value)

	// Close must stop the GC goroutine cleanly.
	store.Close()
}

func TestBadgerStore_EachRange_Reverse(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	txn := store.Update()
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		err := txn.Set([]byte(key), []byte("value"+key))
		require.NoError(t, err)
	}
	err = txn.Commit()
	require.NoError(t, err)

	viewTxn := store.View()
	defer viewTxn.Discard()

	var keys []string
	err = viewTxn.EachRange([]byte("b"), []byte("e\x00"), true, func(key []byte, _ []byte) (bool, error) {
		keys = append(keys, string(key))
		return true, nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"e", "d", "c", "b"}, keys)
}

func TestBadgerStore_EachRange_ReverseEarlyReturn(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	txn := store.Update()
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		err := txn.Set([]byte(key), []byte("value"+key))
		require.NoError(t, err)
	}
	err = txn.Commit()
	require.NoError(t, err)

	viewTxn := store.View()
	defer viewTxn.Discard()

	var keys []string
	err = viewTxn.EachRange([]byte("a"), []byte("e\x00"), true, func(key []byte, _ []byte) (bool, error) {
		keys = append(keys, string(key))
		return len(keys) < 2, nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"e", "d"}, keys)
}

func TestBadgerStore_EachRange_ForwardEarlyReturn(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	txn := store.Update()
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		err := txn.Set([]byte(key), []byte("value"+key))
		require.NoError(t, err)
	}
	err = txn.Commit()
	require.NoError(t, err)

	viewTxn := store.View()
	defer viewTxn.Discard()

	var keys []string
	err = viewTxn.EachRange([]byte("a"), []byte("e"), false, func(key []byte, _ []byte) (bool, error) {
		keys = append(keys, string(key))
		return len(keys) < 2, nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, keys)
}

func TestBadgerStore_EachPrefixKeys_EarlyReturn(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	txn := store.Update()
	for i := 1; i <= 5; i++ {
		err := txn.Set(fmt.Appendf(nil, "p:%d", i), []byte("v"))
		require.NoError(t, err)
	}
	err = txn.Commit()
	require.NoError(t, err)

	viewTxn := store.View()
	defer viewTxn.Discard()

	var count int
	err = viewTxn.EachPrefixKeys([]byte("p:"), func(_ []byte) (bool, error) {
		count++
		return count < 2, nil
	})
	require.NoError(t, err)
	require.Equal(t, 2, count)
}

func TestBadgerStore_Flatten(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// Set up some data
	txn := store.Update()
	for i := range 100 {
		key := fmt.Appendf(nil, "key%d", i)
		value := fmt.Appendf(nil, "value%d", i)
		err := txn.Set(key, value)
		require.NoError(t, err)
	}
	err = txn.Commit()
	require.NoError(t, err)

	// Test Flatten
	err = store.Flatten()
	require.NoError(t, err)

	// Verify data is still accessible
	viewTxn := store.View()
	defer viewTxn.Discard()

	value, err := viewTxn.Get([]byte("key0"))
	require.NoError(t, err)
	require.Equal(t, []byte("value0"), value)

	value, err = viewTxn.Get([]byte("key99"))
	require.NoError(t, err)
	require.Equal(t, []byte("value99"), value)
}

func TestBadgerStore_DeletePrefix(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	txn := store.Update()
	err = txn.Set([]byte("prefix1:key1"), []byte("value1"))
	require.NoError(t, err)
	err = txn.Set([]byte("prefix1:key2"), []byte("value2"))
	require.NoError(t, err)
	err = txn.Set([]byte("prefix2:key1"), []byte("value3"))
	require.NoError(t, err)
	err = txn.Set([]byte("other:key1"), []byte("value4"))
	require.NoError(t, err)
	err = txn.Commit()
	require.NoError(t, err)

	// Deleting a prefix with no keys is a no-op.
	err = store.DeletePrefix([]byte("nothing:"))
	require.NoError(t, err)

	err = store.DeletePrefix([]byte("prefix1:"))
	require.NoError(t, err)

	// Unlike DropPrefix, DeletePrefix goes through MVCC, so the deletions are
	// observed by snapshots taken after it (not by ones taken before).
	viewTxn := store.View()
	defer viewTxn.Discard()

	_, err = viewTxn.Get([]byte("prefix1:key1"))
	require.ErrorIs(t, err, ErrNotFound)
	_, err = viewTxn.Get([]byte("prefix1:key2"))
	require.ErrorIs(t, err, ErrNotFound)

	value, err := viewTxn.Get([]byte("prefix2:key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value3"), value)
	value, err = viewTxn.Get([]byte("other:key1"))
	require.NoError(t, err)
	require.Equal(t, []byte("value4"), value)
}

// TestBadgerStore_DeletePrefixDoesNotBlockOtherWrites is the regression test
// for using stop-the-world DropPrefix on a store shared with live writers: a
// writer on an unrelated prefix must keep succeeding for the whole duration
// of a large prefix sweep (DropPrefix would fail it with badger's
// "writes are blocked" error).
func TestBadgerStore_DeletePrefixDoesNotBlockOtherWrites(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	// A large victim prefix so the sweep spans multiple write-batch chunks.
	const victimKeys = 50000
	err = store.BatchUpdate(func(b *Batch) error {
		for i := 0; i < victimKeys; i++ {
			if err := b.Set(fmt.Appendf(nil, "victim:%08d", i), []byte("v")); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)

	started := make(chan struct{})
	stop := make(chan struct{})
	writerErr := make(chan error, 1)
	go func() {
		defer close(writerErr)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			txn := store.Update()
			if err := txn.Set(fmt.Appendf(nil, "other:%08d", i), []byte("w")); err != nil {
				txn.Discard()
				writerErr <- err
				return
			}
			if err := txn.Commit(); err != nil {
				writerErr <- err
				return
			}
			if i == 0 {
				close(started)
			}
		}
	}()

	// Make sure the writer is live before the sweep starts, so the two
	// genuinely overlap.
	<-started
	err = store.DeletePrefix([]byte("victim:"))
	require.NoError(t, err)
	close(stop)
	require.NoError(t, <-writerErr)

	viewTxn := store.View()
	defer viewTxn.Discard()

	exists, err := viewTxn.PrefixExists([]byte("victim:"))
	require.NoError(t, err)
	require.False(t, exists)

	exists, err = viewTxn.PrefixExists([]byte("other:"))
	require.NoError(t, err)
	require.True(t, exists)
}

func TestBadgerStore_Sync(t *testing.T) {
	t.Run("in-memory is a no-op", func(t *testing.T) {
		s, err := NewBadgerInMemoryStore()
		require.NoError(t, err)
		defer s.Close()

		require.NoError(t, s.Sync())
	})

	t.Run("on-disk keeps committed data across reopen", func(t *testing.T) {
		dir := t.TempDir()
		s, err := NewBadgerStore(DefaultOptions(dir))
		require.NoError(t, err)

		txn := s.Update()
		require.NoError(t, txn.Set([]byte("k"), []byte("v")))
		require.NoError(t, txn.Commit())
		require.NoError(t, s.Sync())
		s.Close()

		s, err = NewBadgerStore(DefaultOptions(dir))
		require.NoError(t, err)
		defer s.Close()

		view := s.View()
		defer view.Discard()
		v, err := view.Get([]byte("k"))
		require.NoError(t, err)
		require.Equal(t, []byte("v"), v)
	})
}

// EachRange gives the keys from lowerBound to upperBound, where a key that begins with upperBound is within it, and the iterator is
// given the longest prefix the two bounds have in common. That must not take away a key of the range, whatever the bounds are to each
// other: with nothing in common, one a prefix of the other, a key that is the upper bound, and keys around the range that are not in it.
func TestBadgerStore_EachRange_ResultDoesNotDependOnThePrefixOfTheBounds(t *testing.T) {
	store, err := NewBadgerInMemoryStore()
	require.NoError(t, err)
	defer store.Close()

	keys := []string{
		"", "a", "a\x00", "aa", "ab", "ab\x00", "abc", "abc\x00", "abcd", "abd", "abz", "ac", "b", "b\x00", "ba", "bb", "c", "\xff", "\xff\xff",
	}
	txn := store.Update()
	for _, k := range keys {
		if k == "" {
			continue // an empty key is not a key
		}
		require.NoError(t, txn.Set([]byte(k), []byte("v:"+k)))
	}
	require.NoError(t, txn.Commit())

	// the bounds: nil, and every key, and some that are not
	bounds := [][]byte{nil}
	for _, k := range keys {
		bounds = append(bounds, []byte(k))
	}
	bounds = append(bounds, []byte("abb"), []byte("abce"), []byte("0"))

	view := store.View()
	defer view.Discard()
	for _, lower := range bounds {
		for _, upper := range bounds {
			var want []string
			for _, k := range keys {
				if k == "" || k < string(lower) {
					continue
				}
				if !(len(upper) == 0 || k <= string(upper) || len(k) >= len(upper) && k[:len(upper)] == string(upper)) {
					continue
				}
				want = append(want, k)
			}
			var got []string
			require.NoError(t, view.EachRange(lower, upper, false, func(key []byte, value []byte) (bool, error) {
				require.Equal(t, "v:"+string(key), string(value))
				got = append(got, string(key))
				return true, nil
			}))
			require.Equal(t, want, got, "EachRange(%q, %q)", lower, upper)
		}
	}
}

// BenchmarkBadgerStore_EachRange_NextToTombstones looks for the first row of a table that has one, with a table next to it that had
// rows written and deleted, which is what a poll of a queue that is nearly empty does. The iterator of EachRange has a Prefix, so
// Badger's prefetch (100 keys from the seek point) stops at the end of the table; without one it goes on into the next table, and over
// every tombstone in it: 0.6 ms with 20,000 deleted rows there and 4.8 ms with 100,000, against 1 µs.
func BenchmarkBadgerStore_EachRange_NextToTombstones(b *testing.B) {
	for _, deleted := range []int{0, 20_000, 100_000} {
		b.Run(fmt.Sprintf("deleted_%d", deleted), func(b *testing.B) {
			store, err := NewBadgerInMemoryStore()
			if err != nil {
				b.Fatal(err)
			}
			defer store.Close()

			key := func(table byte, n int) []byte {
				return []byte{table, byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}
			}
			txn := store.Update()
			if err := txn.Set(key('a', 1), []byte("v")); err != nil {
				b.Fatal(err)
			}
			if err := txn.Commit(); err != nil {
				b.Fatal(err)
			}
			for from := 0; from < deleted; from += 5_000 {
				txn := store.Update()
				for n := from; n < from+5_000; n++ {
					if err := txn.Set(key('c', n), []byte("v")); err != nil {
						b.Fatal(err)
					}
				}
				if err := txn.Commit(); err != nil {
					b.Fatal(err)
				}
				txn = store.Update()
				for n := from; n < from+5_000; n++ {
					if err := txn.Delete(key('c', n)); err != nil {
						b.Fatal(err)
					}
				}
				if err := txn.Commit(); err != nil {
					b.Fatal(err)
				}
			}

			view := store.View()
			defer view.Discard()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				found := 0
				err := view.EachRange(key('a', 0), []byte{'a'}, false, func([]byte, []byte) (bool, error) { found++; return false, nil })
				if err != nil || found != 1 {
					b.Fatalf("found %d, err %v", found, err)
				}
			}
		})
	}
}
