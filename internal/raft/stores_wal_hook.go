package raft

import (
	"sync/atomic"

	"github.com/hashicorp/raft-wal/types"
)

// WalTestHook lets a test replace the file system a replica's raft-wal log keeps
// its segments on, and the size of those segments, to simulate disk failures such
// as a power loss. dir is the replica's WAL directory. A nil vfs leaves the real
// file system in place; a zero segmentSize keeps the default.
type WalTestHook func(dir string) (vfs types.VFS, segmentSize int)

var walTestHook atomic.Pointer[WalTestHook]

// SetWalTestHook installs hook for every raft-wal log opened from now on, and
// returns a func that removes it. It exists for tests only: production code never
// calls it, and the hook is consulted only when a WAL is opened.
func SetWalTestHook(hook WalTestHook) (restore func()) {
	prev := walTestHook.Swap(&hook)
	return func() { walTestHook.Store(prev) }
}

// walTestOverrides returns the file system the installed hook asks for, and the
// segment size to use.
func walTestOverrides(dir string, segmentSize int) (vfs types.VFS, size int) {
	if h := walTestHook.Load(); h != nil && *h != nil {
		if v, sz := (*h)(dir); v != nil {
			if sz > 0 {
				segmentSize = sz
			}
			return v, segmentSize
		}
	}
	return nil, segmentSize
}
