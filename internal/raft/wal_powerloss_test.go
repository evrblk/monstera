package raft

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	hraft "github.com/hashicorp/raft"
	wal "github.com/hashicorp/raft-wal"
	"github.com/hashicorp/raft-wal/metadb"
	"github.com/hashicorp/raft-wal/segment"
	"github.com/hashicorp/raft-wal/types"
	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/internal/integration_test/powerlossfs"
)

// Power-loss tests of the raft-wal Raft store. Raft is correct only if a log
// entry it acknowledged is still there after the power goes out and comes back:
// a follower acknowledges an AppendEntries, and a leader counts its own append,
// only once StoreLogs has returned, so what StoreLogs returned for must be durable.
//
// These tests run the production wiring (Stores, with the log cache in front of
// the WAL) over powerlossfs, which keeps what a file system must keep and nothing
// more, and cut the power at every file operation of a workload that rotates and
// truncates segments constantly, in every way a power loss may treat the bytes
// that were not yet synced.

// walTestSegmentSize makes a segment hold only a handful of entries, so that every
// workload rotates (seals a segment and creates the next) many times.
const walTestSegmentSize = 2048

// entryData is the content of log entry index: deterministic, so that a recovered
// entry can be checked byte for byte, and different for every index and length.
func entryData(index uint64) []byte {
	n := 120 + int(index*37%260)
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(index) ^ byte(i*31)
	}
	return data
}

func entry(index uint64) *hraft.Log {
	return &hraft.Log{Index: index, Term: 1 + index/10, Type: hraft.LogCommand, Data: entryData(index)}
}

// walBatch is one StoreLogs call: indexes first..last.
type walBatch struct{ first, last uint64 }

func (b walBatch) logs() []*hraft.Log {
	var logs []*hraft.Log
	for i := b.first; i <= b.last; i++ {
		logs = append(logs, entry(i))
	}
	return logs
}

// walOutcome is what a workload got acknowledged before the power went out.
type walOutcome struct {
	// acked are the batches StoreLogs returned nil for.
	acked []walBatch
	// inflight is the batch whose StoreLogs failed, or nil.
	inflight *walBatch
	// truncatedTo is the last index of the prefix DeleteRange(1, truncatedTo)
	// returned nil for, 0 if none. inflightTruncation is a truncation that failed.
	truncatedTo        uint64
	inflightTruncation uint64
}

func (o walOutcome) ackedLast() uint64 {
	if len(o.acked) == 0 {
		return 0
	}
	return o.acked[len(o.acked)-1].last
}

// walRig is one replica's raft-wal store over a power-loss file system.
type walRig struct {
	t       *testing.T
	fs      *powerlossfs.FS
	dir     string
	stores  *Stores
	rs      ReplicaStore
	restore func()
}

func newWalRig(t *testing.T, fs *powerlossfs.FS) *walRig {
	t.Helper()
	r := &walRig{t: t, fs: fs, dir: filepath.Join(t.TempDir(), "raft")}
	r.restore = SetWalTestHook(func(string) (types.VFS, int) { return fs, walTestSegmentSize })
	t.Cleanup(r.close)
	r.open()
	return r
}

func (r *walRig) open() {
	r.t.Helper()
	stores, err := OpenStores(r.dir, StoreRaftWal)
	require.NoError(r.t, err)
	rs, err := stores.ForReplica("r1")
	require.NoError(r.t, err)
	r.stores, r.rs = stores, rs
}

func (r *walRig) close() {
	if r.stores != nil {
		r.stores.Close()
		r.stores = nil
	}
	if r.restore != nil {
		r.restore()
		r.restore = nil
	}
}

// cut pulls the plug and brings the power back, without reopening the store: what
// the disk kept is as the power loss left it.
func (r *walRig) cut(mode powerlossfs.Mode, seed int64) powerlossfs.Report {
	r.t.Helper()
	r.fs.PowerOff()
	// A process that dies does not close its files cleanly; nothing written by the
	// shutdown may reach the disk, and with the power off, nothing can.
	r.stores.Close()
	r.stores = nil
	return r.fs.PowerLoss(mode, seed)
}

// powerLoss is cut followed by reopening the store over whatever the disk kept.
func (r *walRig) powerLoss(mode powerlossfs.Mode, seed int64) powerlossfs.Report {
	r.t.Helper()
	rep := r.cut(mode, seed)
	r.open()
	return rep
}

// armCrash makes the power go out at the op-th file operation from now.
func (r *walRig) armCrash(op int, applyLast bool) {
	r.fs.CrashAfterOps(r.fs.Ops()+op, applyLast)
}

// runWorkload appends batches of 1-3 entries, truncating the head of the log once
// (as compaction after a snapshot does), until it is done or an operation fails,
// which is the power going out. It never sees an operation fail otherwise.
func runWorkload(rs ReplicaStore, batches int, rng *rand.Rand) walOutcome {
	var out walOutcome
	next := uint64(1)
	truncateAt := batches * 2 / 3

	for i := 0; i < batches; i++ {
		b := walBatch{first: next, last: next + uint64(rng.IntN(3))}
		if err := rs.Log.StoreLogs(b.logs()); err != nil {
			out.inflight = &b
			return out
		}
		out.acked = append(out.acked, b)
		next = b.last + 1

		if i == truncateAt {
			to := b.last / 2
			if err := rs.Log.DeleteRange(1, to); err != nil {
				out.inflightTruncation = to
				return out
			}
			out.truncatedTo = to
		}
	}
	return out
}

// checkRecovered checks what a recovered log must satisfy after a power loss, and
// returns the first thing it does not:
//
//   - every acknowledged entry that was not truncated is there, byte for byte;
//   - the log is a contiguous run of entries, none of them garbage;
//   - a batch is all or nothing: the log ends at the end of the last acknowledged
//     batch, or at the end of the batch that was in flight, never inside one;
//   - a truncation that was not acknowledged may or may not have happened, but one
//     that was acknowledged has.
//
// inflightSurvived reports whether the batch that was in flight when the power
// went out is in the log.
func checkRecovered(rs ReplicaStore, out walOutcome) (inflightSurvived bool, err error) {
	first, err := rs.Log.FirstIndex()
	if err != nil {
		return false, err
	}
	last, err := rs.Log.LastIndex()
	if err != nil {
		return false, err
	}

	ackedLast := out.ackedLast()
	if len(out.acked) > 0 && last < ackedLast {
		return false, fmt.Errorf("an acknowledged entry was lost: the log ends at %d, entry %d was acknowledged", last, ackedLast)
	}
	switch {
	case last == ackedLast:
	case out.inflight != nil && last == out.inflight.last:
		inflightSurvived = true
	default:
		return false, fmt.Errorf("the log ends at %d, inside a batch: acknowledged up to %d, in flight %v", last, ackedLast, out.inflight)
	}

	// Head truncation.
	if out.truncatedTo > 0 && first < out.truncatedTo+1 {
		return false, fmt.Errorf("an acknowledged truncation to %d came undone: the log starts at %d", out.truncatedTo, first)
	}
	maxFirst := out.truncatedTo + 1
	if out.inflightTruncation > 0 {
		maxFirst = out.inflightTruncation + 1
	}
	if last > 0 && first > maxFirst {
		return false, fmt.Errorf("the log starts at %d, beyond anything that was truncated", first)
	}

	// Everything from first on is readable and unchanged. (Below a truncation that
	// was not acknowledged, entries may or may not remain, and need not be read.)
	for i := first; last > 0 && i <= last; i++ {
		var l hraft.Log
		if err := rs.Log.GetLog(i, &l); err != nil {
			return false, fmt.Errorf("entry %d of %d..%d: %w", i, first, last, err)
		}
		if l.Index != i || !bytes.Equal(entryData(i), l.Data) {
			return false, fmt.Errorf("entry %d is corrupt: index %d, %d bytes, want %d", i, l.Index, len(l.Data), len(entryData(i)))
		}
	}
	return inflightSurvived, nil
}

func requireRecovered(t *testing.T, rs ReplicaStore, out walOutcome) (inflightSurvived bool) {
	t.Helper()
	inflightSurvived, err := checkRecovered(rs, out)
	require.NoError(t, err)
	return inflightSurvived
}

// requireUsable checks the recovered store keeps working: it takes a new append at
// the end of the log, and a clean restart afterwards finds it.
//
// The one thing it tolerates, and only while the raft-wal linked into the build has
// the defect (see sealedTailDefect), is a log that refuses every append with
// ErrSealed after a power loss during the append that seals a segment. Any other
// failure fails the test. wedged reports the tolerated case; the data checks of
// requireRecovered apply to it all the same.
func requireUsable(t *testing.T, r *walRig) (wedged bool) {
	t.Helper()
	last, err := r.rs.Log.LastIndex()
	require.NoError(t, err)
	b := walBatch{first: last + 1, last: last + 2}
	if err := r.rs.Log.StoreLogs(b.logs()); err != nil {
		require.ErrorContains(t, err, wal.ErrSealed.Error(), "the recovered log refuses appends, and not for the sealed-tail reason")
		require.True(t, sealedTailDefect(), "this raft-wal recovers sealed tails, yet the recovered log refuses appends: %v", err)
		return true
	}

	r.stores.Close()
	r.open()
	var l hraft.Log
	require.NoError(t, r.rs.Log.GetLog(b.last, &l))
	require.Equal(t, entryData(b.last), l.Data)
	return false
}

// sealedTailDefect reports whether the raft-wal in this build fails to recover from
// a power loss that interrupts the sealing of a segment. It is probed once, on the
// bare library, by cutting the power at every file operation of a workload that
// seals segments and looking for a log that then refuses appends with ErrSealed.
//
// raft-wal v0.5.0 does have the defect. The segment that a batch fills is sealed
// by that very batch (its index and commit frames are written and synced with the
// entries), and only afterwards does a background rotation record the seal in the
// metadata and create the next segment. If the power goes out in between, recovery
// finds a sealed tail (its README, "Recovery" step 4, says it will "mark the
// segment as sealed and return the seal info"), but wal.Open never completes the
// rotation, so the tail stays the tail and every append fails: the replica can
// never write again. A seal torn by the power loss is worse still: recovery
// rewinds to the previous commit, but keeps the index offset it saw on the way, so
// the segment that is not sealed is treated as sealed too. The probe tells a
// library that has been fixed from one that has not, so that the tests turn strict
// by themselves when raft-wal is.
var sealedTailDefect = sync.OnceValue(func() bool {
	for op := 1; op <= 80; op++ {
		if probeWedgesAtOp(op) {
			return true
		}
	}
	return false
})

// probeWedgesAtOp runs a raw raft-wal over a power-loss file system, cuts the power
// just after its op-th file operation, and reports whether the recovered log
// refuses appends with ErrSealed.
func probeWedgesAtOp(op int) bool {
	dir, err := os.MkdirTemp("", "wal-probe")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	fs := powerlossfs.New()
	open := func() *wal.WAL {
		w, err := wal.Open(dir,
			wal.WithSegmentSize(walTestSegmentSize),
			wal.WithSegmentFiler(segment.NewFiler(dir, fs)),
			wal.WithMetaStore(&metadb.BoltMetaDB{}),
			wal.WithLogger(hclog.NewNullLogger()))
		if err != nil {
			panic(err)
		}
		return w
	}

	w := open()
	fs.CrashAfterOps(fs.Ops()+op, true)
	for i := uint64(1); i <= 40; i++ {
		if err := w.StoreLogs([]*hraft.Log{entry(i)}); err != nil {
			break
		}
	}
	fs.PowerOff()
	_ = w.Close()
	fs.PowerLoss(powerlossfs.Drop, int64(op))

	w = open()
	defer w.Close()
	last, err := w.LastIndex()
	if err != nil {
		panic(err)
	}
	err = w.StoreLogs([]*hraft.Log{entry(last + 1)})
	return errors.Is(err, wal.ErrSealed)
}

// TestRawRaftWalSealedTailDefect records what the library in this build does after
// a power loss during a seal (see sealedTailDefect). With raft-wal v0.5.0, as
// pinned, the defect must be there: if it is not, either raft-wal was fixed and
// the tolerance in requireUsable has become dead weight, or the probe broke.
func TestRawRaftWalSealedTailDefect(t *testing.T) {
	defect := sealedTailDefect()
	t.Logf("raft-wal sealed-tail defect present: %v", defect)

	bi, ok := debug.ReadBuildInfo()
	require.True(t, ok)
	for _, dep := range bi.Deps {
		if dep.Path == "github.com/hashicorp/raft-wal" && dep.Replace == nil && dep.Version == "v0.5.0" {
			require.True(t, defect, "raft-wal v0.5.0 is known to fail to recover a sealed tail; the probe no longer sees it")
		}
	}
}

var powerLossModes = []powerlossfs.Mode{powerlossfs.Drop, powerlossfs.Prefix, powerlossfs.Torn}

// TestWalPowerLossAtEveryOperation cuts the power at every file operation of a
// workload — before the operation takes effect and just after — and under every
// kind of loss, and checks that the log that comes back keeps everything it
// acknowledged.
func TestWalPowerLossAtEveryOperation(t *testing.T) {
	const batches = 24

	// A clean run tells how many file operations the workload makes. (Segment
	// rotation runs in the background, so the number varies a little between runs;
	// crash points are taken past it to be safe.)
	calibration := powerlossfs.New()
	rig := newWalRig(t, calibration)
	opsAfterOpen := calibration.Ops()
	clean := runWorkload(rig.rs, batches, rand.New(rand.NewPCG(1, 1)))
	require.Len(t, clean.acked, batches)
	totalOps := calibration.Ops() - opsAfterOpen
	rig.close()
	require.Greater(t, totalOps, 40, "the workload must be long enough to rotate and truncate")

	var (
		crashes, survived, lost, wedgedRuns, runs int
		// wedgedSealed: the batch that sealed the segment is in the recovered log
		// (the seal committed, but the rotation that records it never ran).
		// wedgedTorn: it is not (the seal was torn, and recovery rewound past it).
		wedgedSealed, wedgedTorn int
		report                   powerlossfs.Report
	)
	for _, mode := range powerLossModes {
		for op := 1; op <= totalOps+4; op++ {
			for _, applyLast := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/op%d/applied=%v", mode, op, applyLast), func(t *testing.T) {
					fs := powerlossfs.New()
					rig := newWalRig(t, fs)
					rig.armCrash(op, applyLast)

					out := runWorkload(rig.rs, batches, rand.New(rand.NewPCG(1, 1)))
					if fs.Dead() {
						crashes++
					}
					rep := rig.powerLoss(mode, int64(op)*7+int64(mode))
					report.FilesLost += rep.FilesLost
					report.UnsyncedWrites += rep.UnsyncedWrites
					report.FragmentsGarbled += rep.FragmentsGarbled

					inflightSurvived := requireRecovered(t, rig.rs, out)
					if inflightSurvived {
						survived++
					} else if out.inflight != nil {
						lost++
					}
					if requireUsable(t, rig) {
						wedgedRuns++
						if inflightSurvived {
							wedgedSealed++
						} else {
							wedgedTorn++
						}
					}
					runs++
				})
			}
		}
	}
	t.Logf("%d power losses over a %d-operation workload; %d left the log unable to take appends (raft-wal sealed-tail defect): %d with the seal committed, %d with the seal torn",
		runs, totalOps, wedgedRuns, wedgedSealed, wedgedTorn)

	// The sweep must not be vacuous: it has to have cut the power in the middle of
	// writes, lost files that were never synced, garbled real bytes, and seen an
	// in-flight batch both survive and not.
	require.Positive(t, crashes, "no run lost power")
	require.Positive(t, report.UnsyncedWrites, "no write was ever pending at a power loss")
	require.Positive(t, report.FilesLost, "no newly created segment was ever lost")
	require.Positive(t, report.FragmentsGarbled, "no sector was ever garbled")
	require.Positive(t, survived, "an in-flight batch never survived a power loss")
	require.Positive(t, lost, "an in-flight batch never failed to survive a power loss")
}

// TestWalPowerLossAtRandomPoints is the same check on longer workloads with the
// power cut at random operations and with random losses. The seed of a failing
// run is in its name.
func TestWalPowerLossAtRandomPoints(t *testing.T) {
	const runs, batches = 150, 40

	master := rand.New(rand.NewPCG(20260101, 7))
	for run := 0; run < runs; run++ {
		seed := master.Int64()
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(uint64(seed), 99))
			mode := powerLossModes[rng.IntN(len(powerLossModes))]

			fs := powerlossfs.New()
			rig := newWalRig(t, fs)
			rig.armCrash(10+rng.IntN(130), rng.IntN(2) == 0)

			out := runWorkload(rig.rs, batches, rng)
			rig.powerLoss(mode, seed)

			requireRecovered(t, rig.rs, out)
			requireUsable(t, rig)
		})
	}
}

// TestWalPowerLossWithoutACrash: a power loss at a quiet moment loses nothing the
// log acknowledged, however the unsynced bytes are treated (here there are none).
func TestWalPowerLossWithoutACrash(t *testing.T) {
	for _, mode := range powerLossModes {
		t.Run(mode.String(), func(t *testing.T) {
			rig := newWalRig(t, powerlossfs.New())
			out := runWorkload(rig.rs, 30, rand.New(rand.NewPCG(3, 3)))
			require.Len(t, out.acked, 30)
			require.NotZero(t, out.truncatedTo)

			rig.powerLoss(mode, 5)

			requireRecovered(t, rig.rs, out)
			first, err := rig.rs.Log.FirstIndex()
			require.NoError(t, err)
			last, err := rig.rs.Log.LastIndex()
			require.NoError(t, err)
			require.Equal(t, out.ackedLast(), last)
			require.EqualValues(t, out.truncatedTo+1, first, "a quiet power loss undid a truncation")
		})
	}
}

// TestWalPowerLossNegativeControl shows the checks above can fail: on a disk that
// acknowledges syncs it does not honour, the same workload followed by the same
// power loss loses acknowledged entries, and requireRecovered says so. Without it
// a recovery check that never looked at anything would pass too.
func TestWalPowerLossNegativeControl(t *testing.T) {
	// The sound disk keeps everything.
	sound := newWalRig(t, powerlossfs.New())
	out := runWorkload(sound.rs, 12, rand.New(rand.NewPCG(1, 1)))
	require.Len(t, out.acked, 12)
	sound.powerLoss(powerlossfs.Drop, 1)
	requireRecovered(t, sound.rs, out)

	// The lying disk does not.
	fs := powerlossfs.New()
	fs.LieAboutSync()
	lying := newWalRig(t, fs)
	out = runWorkload(lying.rs, 12, rand.New(rand.NewPCG(1, 1)))
	require.Len(t, out.acked, 12, "the lying disk acknowledges everything")
	lying.cut(powerlossfs.Drop, 1)

	// Everything it acknowledged is gone, its segment files with it, while the
	// metadata that lists them (not on this disk) survived: raft-wal then either
	// refuses to open the log, or opens one that is missing what was acknowledged.
	stores, err := OpenStores(lying.dir, StoreRaftWal)
	if err == nil {
		defer stores.Close()
		var rs ReplicaStore
		rs, err = stores.ForReplica("r1")
		if err == nil {
			_, err = checkRecovered(rs, out)
			require.Error(t, err, "a disk that lies about sync must lose acknowledged entries, or this test proves nothing")
			require.ErrorContains(t, err, "acknowledged entry was lost")
		}
	}
	t.Logf("what the lying disk's power loss did: %v", err)
}

// TestWalPowerLossDuringFirstOpen cuts the power while the WAL of a new replica is
// being created: whatever it got to, a reopen finds an empty log that works.
func TestWalPowerLossDuringFirstOpen(t *testing.T) {
	for _, mode := range powerLossModes {
		for op := 1; op <= 4; op++ {
			for _, applyLast := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/op%d/applied=%v", mode, op, applyLast), func(t *testing.T) {
					fs := powerlossfs.New()
					fs.CrashAfterOps(op, applyLast)
					rig := &walRig{t: t, fs: fs, dir: filepath.Join(t.TempDir(), "raft")}
					rig.restore = SetWalTestHook(func(string) (types.VFS, int) { return fs, walTestSegmentSize })
					t.Cleanup(rig.close)

					if stores, err := OpenStores(rig.dir, StoreRaftWal); err == nil {
						_, _ = stores.ForReplica("r1") // may fail: the power went out
						stores.Close()
					}
					fs.PowerOff()
					fs.PowerLoss(mode, int64(op))

					rig.open()
					first, err := rig.rs.Log.FirstIndex()
					require.NoError(t, err)
					last, err := rig.rs.Log.LastIndex()
					require.NoError(t, err)
					require.EqualValues(t, 0, first)
					require.EqualValues(t, 0, last)
					require.False(t, requireUsable(t, rig), "a new replica's log must take appends")
				})
			}
		}
	}
}

// TestWalFailedOpenCanBeRetried: when opening a replica's WAL fails partway, a
// second attempt must go through. raft-wal leaves its metadata file locked after
// a failed open, so without Stores closing it the retry blocks for ever: and
// the retry runs under the node's lock, so the node with it. The attempts run in
// a goroutine so that the failure of this test is a failure, not a hang.
func TestWalFailedOpenCanBeRetried(t *testing.T) {
	fs := powerlossfs.New()
	fs.PowerOff() // creating the first segment fails
	rig := &walRig{t: t, fs: fs, dir: filepath.Join(t.TempDir(), "raft")}
	rig.restore = SetWalTestHook(func(string) (types.VFS, int) { return fs, walTestSegmentSize })
	t.Cleanup(rig.close)

	done := make(chan error, 1)
	go func() {
		stores, err := OpenStores(rig.dir, StoreRaftWal)
		if err != nil {
			done <- err
			return
		}
		defer stores.Close()
		if _, err := stores.ForReplica("r1"); err == nil {
			done <- fmt.Errorf("opening a WAL on a disk that is off must fail")
			return
		}

		fs.PowerLoss(powerlossfs.Drop, 1) // the power is back
		_, err = stores.ForReplica("r1")
		done <- err
	}()

	select {
	case err := <-done:
		require.NoError(t, err, "the retry of a failed open must succeed")
	case <-time.After(20 * time.Second):
		t.Fatal("retrying a failed open of a replica's WAL blocks: its metadata file is still locked")
	}
}
