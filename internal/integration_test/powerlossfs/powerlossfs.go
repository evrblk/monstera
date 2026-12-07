// Package powerlossfs is an in-memory file system, in the shape of raft-wal's
// VFS, that models what survives a power loss — for tests that must show a
// write-ahead log keeps what it acknowledged.
//
// It follows the same idea as testcore.PowerLossDisk one level down, at the level
// of files: a write lands in a volatile cache and survives a power loss only once
// the file has been synced. The model is as strict as real disks are allowed to
// be, and no stricter:
//
//   - A file's directory entry is durable only after its first Sync (hashicorp's
//     file system fsyncs the parent directory then), so a file created and never
//     synced is gone after a power loss. Delete is durable at once.
//   - Bytes written since a file's last Sync may reach the disk in whole, in part,
//     or garbled (see Mode). Bytes covered by a Sync always survive, including
//     those sharing a sector with an unsynced write: a torn write alters only the
//     bytes it wrote (powersafe overwrites, the assumption raft-wal documents).
//   - A power loss can happen at any file operation, before or after it takes
//     effect (CrashAfterOps), and invalidates every open file handle.
package powerlossfs

import (
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"sort"
	"sync"

	"github.com/hashicorp/raft-wal/types"
)

// ErrPowerLoss is returned by every operation while the power is off.
var ErrPowerLoss = errors.New("powerlossfs: power lost")

// sectorSize is the granularity at which a torn write persists or does not.
const sectorSize = 512

// Mode is what a power loss does to the bytes written since each file's last
// Sync.
type Mode int

const (
	// Drop: none of them reaches the disk.
	Drop Mode = iota
	// Prefix: the first k writes reach the disk intact, in order, the rest do not.
	Prefix
	// Torn: every sector of every such write independently reaches the disk
	// intact, does not reach it, or is replaced with garbage.
	Torn
)

func (m Mode) String() string {
	switch m {
	case Drop:
		return "Drop"
	case Prefix:
		return "Prefix"
	case Torn:
		return "Torn"
	}
	return fmt.Sprintf("Mode(%d)", int(m))
}

// Report describes what a PowerLoss did.
type Report struct {
	// FilesLost is the number of files whose creation had not been synced.
	FilesLost int
	// UnsyncedWrites is the number of writes that had not been synced.
	UnsyncedWrites int
	// FragmentsKept, FragmentsDropped and FragmentsGarbled count the pieces
	// (whole writes for Prefix, sectors for Torn) of those writes by their fate.
	FragmentsKept, FragmentsDropped, FragmentsGarbled int
}

type write struct {
	off  int64
	data []byte
}

type file struct {
	// created is whether the directory entry survives a power loss.
	created bool
	// durable is the content that survives a power loss.
	durable []byte
	// cur is the content readers see.
	cur []byte
	// unsynced are the writes since the last sync, in order.
	unsynced []write
}

// FS is the file system. The zero value is not usable; use New.
type FS struct {
	mu    sync.Mutex
	files map[string]*file
	// epoch is bumped by every power loss; a handle of an older epoch is dead.
	epoch uint64
	// dead is set while the power is off.
	dead bool
	// ops counts mutating operations (Create, Delete, WriteAt, Sync).
	ops int
	// crashAt, if > 0, is the operation number at which the power goes off;
	// crashApply says whether that operation takes effect first.
	crashAt    int
	crashApply bool
	// syncLies makes Sync report success without making anything durable.
	syncLies bool
	// crashAtSync turns the power off at the next Sync, before it takes effect.
	crashAtSync bool
}

var _ types.VFS = (*FS)(nil)

// New returns an empty file system with the power on.
func New() *FS {
	return &FS{files: map[string]*file{}}
}

func key(dir, name string) string { return dir + "/" + name }

// LieAboutSync makes every Sync report success without making anything durable:
// a disk (or a log) that acknowledges writes it did not persist. It is the
// negative control of a power-loss test.
func (f *FS) LieAboutSync() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncLies = true
}

// Ops returns how many mutating operations (Create, Delete, WriteAt, Sync) have
// been attempted so far.
func (f *FS) Ops() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ops
}

// CrashAfterOps turns the power off at the n-th mutating operation (counted from
// the creation of the file system, so n > Ops() arms a crash in the future).
// With applyLast the operation takes effect first, and the caller is still told
// it failed — a write that reached the cache, a sync that completed just as the
// power went; otherwise it does not happen.
func (f *FS) CrashAfterOps(n int, applyLast bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.crashAt = n
	f.crashApply = applyLast
}

// CrashAtNextSync turns the power off at the next Sync of any file, before that
// sync takes effect. Whatever was written to the file since its last sync is then
// still unsynced when the power goes: the moment a write-ahead log is most
// exposed, and a window too narrow to hit by pulling the plug at random.
func (f *FS) CrashAtNextSync() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.crashAtSync = true
}

// PowerOff turns the power off now: every operation, on every open handle, fails
// until PowerLoss.
func (f *FS) PowerOff() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dead = true
}

// Dead reports whether the power is off.
func (f *FS) Dead() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dead
}

// step accounts for a mutating operation and reports what to do with it: whether
// it may proceed, and whether the power goes off with it. Called with f.mu held.
func (f *FS) step() (proceed bool, err error) {
	if f.dead {
		return false, ErrPowerLoss
	}
	f.ops++
	if f.crashAt > 0 && f.ops >= f.crashAt {
		f.crashAt = 0
		f.dead = true
		return f.crashApply, ErrPowerLoss
	}
	return true, nil
}

// PowerLoss applies a power loss to the disk, as seen when the power comes back,
// and powers on again. Every handle opened before it is dead. seed makes the
// choices of Prefix and Torn reproducible.
func (f *FS) PowerLoss(mode Mode, seed int64) Report {
	f.mu.Lock()
	defer f.mu.Unlock()

	rng := rand.New(rand.NewPCG(uint64(seed), 0x9e3779b97f4a7c15))
	var rep Report

	// Deterministic order, so a seed reproduces a run.
	names := make([]string, 0, len(f.files))
	for name := range f.files {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		fl := f.files[name]
		if !fl.created {
			delete(f.files, name)
			rep.FilesLost++
			continue
		}

		rep.UnsyncedWrites += len(fl.unsynced)
		switch mode {
		case Drop:
			rep.FragmentsDropped += len(fl.unsynced)
		case Prefix:
			k := rng.IntN(len(fl.unsynced) + 1)
			for i, w := range fl.unsynced {
				if i < k {
					apply(&fl.durable, w.off, w.data)
					rep.FragmentsKept++
				} else {
					rep.FragmentsDropped++
				}
			}
		case Torn:
			for _, w := range fl.unsynced {
				for start := w.off; start < w.off+int64(len(w.data)); {
					// A fragment ends at the end of its sector or of the write.
					end := (start/sectorSize + 1) * sectorSize
					end = min(end, w.off+int64(len(w.data)))
					piece := w.data[start-w.off : end-w.off]
					switch rng.IntN(3) {
					case 0:
						apply(&fl.durable, start, piece)
						rep.FragmentsKept++
					case 1:
						rep.FragmentsDropped++
					default:
						garbage := make([]byte, len(piece))
						for i := range garbage {
							garbage[i] = byte(rng.Uint32())
						}
						apply(&fl.durable, start, garbage)
						rep.FragmentsGarbled++
					}
					start = end
				}
			}
		}
		fl.unsynced = nil
		fl.cur = append([]byte(nil), fl.durable...)
	}

	f.epoch++
	f.dead = false
	f.crashAt = 0
	f.crashAtSync = false
	return rep
}

// apply writes data at off into buf, growing it with zeros as needed.
func apply(buf *[]byte, off int64, data []byte) {
	if end := off + int64(len(data)); end > int64(len(*buf)) {
		*buf = append(*buf, make([]byte, end-int64(len(*buf)))...)
	}
	copy((*buf)[off:], data)
}

// ListDir returns the names of the files in dir, in lexicographical order.
func (f *FS) ListDir(dir string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead {
		return nil, ErrPowerLoss
	}
	prefix := dir + "/"
	var names []string
	for k := range f.files {
		if len(k) > len(prefix) && k[:len(prefix)] == prefix {
			names = append(names, k[len(prefix):])
		}
	}
	sort.Strings(names)
	return names, nil
}

// Create creates a file of the given size, zero-filled.
func (f *FS) Create(dir, name string, size uint64) (types.WritableFile, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	proceed, err := f.step()
	if proceed {
		if _, exists := f.files[key(dir, name)]; exists {
			return nil, &os.PathError{Op: "create", Path: key(dir, name), Err: os.ErrExist}
		}
		f.files[key(dir, name)] = &file{
			durable: make([]byte, size),
			cur:     make([]byte, size),
		}
	}
	if err != nil {
		return nil, err
	}
	return &handle{fs: f, file: f.files[key(dir, name)], epoch: f.epoch, writable: true}, nil
}

// Delete removes a file, durably.
func (f *FS) Delete(dir, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	proceed, err := f.step()
	if proceed {
		if _, exists := f.files[key(dir, name)]; !exists {
			return &os.PathError{Op: "remove", Path: key(dir, name), Err: os.ErrNotExist}
		}
		delete(f.files, key(dir, name))
	}
	return err
}

func (f *FS) open(dir, name string, writable bool) (*handle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead {
		return nil, ErrPowerLoss
	}
	fl, ok := f.files[key(dir, name)]
	if !ok {
		return nil, &os.PathError{Op: "open", Path: key(dir, name), Err: os.ErrNotExist}
	}
	return &handle{fs: f, file: fl, epoch: f.epoch, writable: writable}, nil
}

// OpenReader opens an existing file for reading.
func (f *FS) OpenReader(dir, name string) (types.ReadableFile, error) {
	h, err := f.open(dir, name, false)
	if err != nil {
		return nil, err
	}
	return h, nil
}

// OpenWriter opens an existing file for reading and writing.
func (f *FS) OpenWriter(dir, name string) (types.WritableFile, error) {
	h, err := f.open(dir, name, true)
	if err != nil {
		return nil, err
	}
	return h, nil
}

// handle is an open file. It dies with the power loss that follows its opening.
type handle struct {
	fs       *FS
	file     *file
	epoch    uint64
	writable bool
}

var _ types.WritableFile = (*handle)(nil)

// alive reports whether the handle may be used. Called with fs.mu held.
func (h *handle) alive() error {
	if h.fs.dead || h.epoch != h.fs.epoch {
		return ErrPowerLoss
	}
	return nil
}

func (h *handle) ReadAt(p []byte, off int64) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if err := h.alive(); err != nil {
		return 0, err
	}
	if off >= int64(len(h.file.cur)) {
		return 0, io.EOF
	}
	n := copy(p, h.file.cur[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (h *handle) WriteAt(p []byte, off int64) (int, error) {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if !h.writable {
		return 0, errors.New("powerlossfs: file opened read-only")
	}
	if h.epoch != h.fs.epoch {
		return 0, ErrPowerLoss
	}
	proceed, err := h.fs.step()
	if proceed {
		data := append([]byte(nil), p...)
		apply(&h.file.cur, off, data)
		h.file.unsynced = append(h.file.unsynced, write{off: off, data: data})
	}
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (h *handle) Sync() error {
	h.fs.mu.Lock()
	defer h.fs.mu.Unlock()
	if h.epoch != h.fs.epoch {
		return ErrPowerLoss
	}
	if h.fs.crashAtSync && !h.fs.dead {
		h.fs.crashAtSync = false
		h.fs.dead = true
		return ErrPowerLoss
	}
	proceed, err := h.fs.step()
	if proceed && !h.fs.syncLies {
		for _, w := range h.file.unsynced {
			apply(&h.file.durable, w.off, w.data)
		}
		h.file.unsynced = nil
		// The first sync also makes the directory entry durable.
		h.file.created = true
	}
	return err
}

// Close never fails and never persists anything: closing a file does not sync it.
func (h *handle) Close() error { return nil }
