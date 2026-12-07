package powerlossfs

import (
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func newFile(t *testing.T, fs *FS, size uint64) (*FS, interface {
	WriteAt([]byte, int64) (int, error)
	ReadAt([]byte, int64) (int, error)
	Sync() error
	Close() error
}) {
	t.Helper()
	f, err := fs.Create("d", "f", size)
	require.NoError(t, err)
	return fs, f
}

func content(t *testing.T, fs *FS, size int) []byte {
	t.Helper()
	r, err := fs.OpenReader("d", "f")
	require.NoError(t, err)
	buf := make([]byte, size)
	_, _ = r.ReadAt(buf, 0)
	return buf
}

func TestSyncedWritesSurviveEveryPowerLoss(t *testing.T) {
	for _, mode := range []Mode{Drop, Prefix, Torn} {
		t.Run(mode.String(), func(t *testing.T) {
			fs, f := newFile(t, New(), 2048)
			_, err := f.WriteAt([]byte("durable"), 100)
			require.NoError(t, err)
			require.NoError(t, f.Sync())
			// Written after the sync, in the same sector as the synced bytes.
			_, err = f.WriteAt([]byte("volatile-volatile"), 107)
			require.NoError(t, err)

			fs.PowerLoss(mode, 1)

			got := content(t, fs, 124)
			require.Equal(t, []byte("durable"), got[100:107], "bytes covered by a sync must survive any power loss")
		})
	}
}

func TestUnsyncedWritesAreDroppedByDrop(t *testing.T) {
	fs, f := newFile(t, New(), 1024)
	_, _ = f.WriteAt([]byte("synced"), 0)
	require.NoError(t, f.Sync())
	_, _ = f.WriteAt([]byte("lost!!"), 6)

	rep := fs.PowerLoss(Drop, 0)
	require.Equal(t, 1, rep.UnsyncedWrites)
	require.Equal(t, 1, rep.FragmentsDropped)
	require.Equal(t, append([]byte("synced"), make([]byte, 6)...), content(t, fs, 12))
}

func TestPrefixKeepsWritesInOrder(t *testing.T) {
	// Over many seeds, what survives is always a prefix of the unsynced writes.
	seen := map[int]bool{}
	for seed := int64(0); seed < 60; seed++ {
		fs, f := newFile(t, New(), 64)
		require.NoError(t, f.Sync())
		for i := 0; i < 4; i++ {
			_, _ = f.WriteAt([]byte{byte(i + 1)}, int64(i))
		}
		fs.PowerLoss(Prefix, seed)
		got := content(t, fs, 4)
		kept := 0
		for kept < 4 && got[kept] == byte(kept+1) {
			kept++
		}
		for _, b := range got[kept:] {
			require.Zero(t, b, "seed %d: a write survived behind one that did not: %v", seed, got)
		}
		seen[kept] = true
	}
	require.Len(t, seen, 5, "Prefix should exercise every prefix length")
}

func TestTornGarblesOnlyUnsyncedBytes(t *testing.T) {
	garbled := 0
	for seed := int64(0); seed < 200; seed++ {
		fs, f := newFile(t, New(), 4096)
		synced := make([]byte, 700)
		for i := range synced {
			synced[i] = 0xAA
		}
		_, _ = f.WriteAt(synced, 0)
		require.NoError(t, f.Sync())
		// One write spanning the synced bytes' last sector and several more.
		unsynced := make([]byte, 2000)
		for i := range unsynced {
			unsynced[i] = 0xBB
		}
		_, _ = f.WriteAt(unsynced, 700)

		rep := fs.PowerLoss(Torn, seed)
		garbled += rep.FragmentsGarbled

		got := content(t, fs, 4096)
		require.Equal(t, synced, got[:700], "seed %d: a torn write altered bytes that were synced", seed)
		for _, b := range got[2700:] {
			require.Zero(t, b, "seed %d: bytes beyond every write changed", seed)
		}
	}
	require.Positive(t, garbled, "Torn never garbled anything")
}

func TestFileCreationIsDurableOnlyAfterItsFirstSync(t *testing.T) {
	fs := New()
	_, err := fs.Create("d", "synced", 16)
	require.NoError(t, err)
	f, err := fs.Create("d", "kept", 16)
	require.NoError(t, err)
	require.NoError(t, f.Sync())

	rep := fs.PowerLoss(Drop, 0)
	require.Equal(t, 1, rep.FilesLost)

	names, err := fs.ListDir("d")
	require.NoError(t, err)
	require.Equal(t, []string{"kept"}, names)

	_, err = fs.OpenWriter("d", "synced")
	require.True(t, errors.Is(err, os.ErrNotExist), "a missing file must report os.ErrNotExist, which raft-wal's recovery tests for")
}

func TestDeleteIsDurable(t *testing.T) {
	fs, f := newFile(t, New(), 16)
	require.NoError(t, f.Sync())
	require.NoError(t, fs.Delete("d", "f"))
	fs.PowerLoss(Drop, 0)
	_, err := fs.OpenReader("d", "f")
	require.True(t, errors.Is(err, os.ErrNotExist))
}

func TestCrashAfterOps(t *testing.T) {
	for _, apply := range []bool{false, true} {
		fs := New()
		f, err := fs.Create("d", "f", 64) // op 1
		require.NoError(t, err)
		require.NoError(t, f.Sync()) // op 2
		fs.CrashAfterOps(4, apply)
		_, err = f.WriteAt([]byte("a"), 0) // op 3
		require.NoError(t, err)

		_, err = f.WriteAt([]byte("b"), 1) // op 4: the power goes
		require.ErrorIs(t, err, ErrPowerLoss)
		require.True(t, fs.Dead())

		// Everything fails until the power loss, on old and new handles alike.
		require.ErrorIs(t, f.Sync(), ErrPowerLoss)
		_, err = fs.OpenReader("d", "f")
		require.ErrorIs(t, err, ErrPowerLoss)

		fs.PowerLoss(Prefix, 7)
		require.False(t, fs.Dead())
		// The old handle died with the power loss.
		require.ErrorIs(t, f.Sync(), ErrPowerLoss)
		_, err = f.WriteAt([]byte("c"), 2)
		require.ErrorIs(t, err, ErrPowerLoss)
	}
}

func TestCrashApplyDecidesWhetherTheLastOpHappened(t *testing.T) {
	for _, apply := range []bool{false, true} {
		fs := New()
		f, err := fs.Create("d", "f", 16) // op 1
		require.NoError(t, err)
		fs.CrashAfterOps(2, apply)
		require.ErrorIs(t, f.Sync(), ErrPowerLoss) // op 2

		rep := fs.PowerLoss(Drop, 0)
		if apply {
			require.Zero(t, rep.FilesLost, "the sync completed just as the power went: the file is durable")
		} else {
			require.Equal(t, 1, rep.FilesLost)
		}
	}
}

func TestLieAboutSync(t *testing.T) {
	fs, f := newFile(t, New(), 16)
	fs.LieAboutSync()
	_, _ = f.WriteAt([]byte("acked"), 0)
	require.NoError(t, f.Sync(), "a lying disk reports success")

	rep := fs.PowerLoss(Drop, 0)
	require.Equal(t, 1, rep.FilesLost, "and keeps nothing: not even the file")
}

func TestCloseDoesNotPersist(t *testing.T) {
	fs, f := newFile(t, New(), 16)
	require.NoError(t, f.Sync())
	_, _ = f.WriteAt([]byte("x"), 0)
	require.NoError(t, f.Close())
	fs.PowerLoss(Drop, 0)
	require.Equal(t, make([]byte, 1), content(t, fs, 1))
}

func TestPowerLossIsReproducible(t *testing.T) {
	run := func() []byte {
		fs, f := newFile(t, New(), 4096)
		require.NoError(t, f.Sync())
		for i := 0; i < 10; i++ {
			_, _ = f.WriteAt([]byte("0123456789abcdef0123456789abcdef0123456789abcdef"), int64(i*300))
		}
		fs.PowerLoss(Torn, 42)
		return content(t, fs, 4096)
	}
	require.Equal(t, run(), run())
}

func TestCrashAtNextSyncLeavesTheWritePending(t *testing.T) {
	fs, f := newFile(t, New(), 64)
	require.NoError(t, f.Sync())
	_, err := f.WriteAt([]byte("pending"), 0)
	require.NoError(t, err)

	fs.CrashAtNextSync()
	require.ErrorIs(t, f.Sync(), ErrPowerLoss, "the sync does not complete")
	require.True(t, fs.Dead())

	rep := fs.PowerLoss(Drop, 0)
	require.Equal(t, 1, rep.UnsyncedWrites, "the write before the sync that never was is still unsynced")
	require.Equal(t, make([]byte, 7), content(t, fs, 7))
}
