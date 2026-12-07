package raft

// Raft log store comparison: Monstera's Badger-backed store (shared by all
// replicas of a node, or one per replica) against hashicorp/raft-wal (one WAL per
// replica). Every variant syncs on every append, as Raft requires.
//
//	go test -run '^$' -bench LogStore -benchtime 3s ./internal/raft
//	LOGSTORE_FOOTPRINT=1 go test -run LogStoreFootprint -v ./internal/raft
//
// Results depend heavily on the filesystem under TMPDIR (fsync cost); run on a
// real disk to measure durability cost and on tmpfs to measure the library's own
// CPU cost.

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	wal "github.com/hashicorp/raft-wal"
	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera/store"
)

type logStore interface {
	hraft.LogStore
	hraft.StableStore
}

type storeVariant struct {
	name string
	// open opens n replicas' stores under root. The returned func closes all of them.
	open func(tb testing.TB, root string, n int) ([]logStore, func())
}

var storeVariants = []storeVariant{
	{"badger-shared", openBadgerShared},
	{"badger-per-replica", openBadgerPerReplica},
	{"raftwal-64MiB", openRaftWAL(64 << 20)},
	{"raftwal-4MiB", openRaftWAL(4 << 20)},
}

func replicaID(i int) string { return fmt.Sprintf("replica-%03d", i) }

func openBadgerShared(tb testing.TB, root string, n int) ([]logStore, func()) {
	bs, err := store.NewBadgerStore(store.DefaultOptions(filepath.Join(root, "shared")).WithSyncWrites(true))
	require.NoError(tb, err)
	stores := make([]logStore, n)
	for i := range stores {
		stores[i] = NewHraftBadgerStore(bs, []byte(replicaID(i)), &protoLogCodec{})
	}
	return stores, bs.Close
}

func openBadgerPerReplica(tb testing.TB, root string, n int) ([]logStore, func()) {
	stores := make([]logStore, n)
	dbs := make([]*store.BadgerStore, n)
	for i := range stores {
		bs, err := store.NewBadgerStore(store.DefaultOptions(filepath.Join(root, replicaID(i))).WithSyncWrites(true))
		require.NoError(tb, err)
		dbs[i] = bs
		stores[i] = NewHraftBadgerStore(bs, []byte(replicaID(i)), &protoLogCodec{})
	}
	return stores, func() {
		for _, d := range dbs {
			d.Close()
		}
	}
}

func openRaftWAL(segmentSize int) func(tb testing.TB, root string, n int) ([]logStore, func()) {
	return func(tb testing.TB, root string, n int) ([]logStore, func()) {
		stores := make([]logStore, n)
		wals := make([]*wal.WAL, n)
		for i := range stores {
			dir := filepath.Join(root, replicaID(i))
			require.NoError(tb, os.MkdirAll(dir, 0o755)) // wal.Open does not create it
			w, err := wal.Open(dir, wal.WithSegmentSize(segmentSize))
			require.NoError(tb, err)
			wals[i] = w
			stores[i] = w
		}
		return stores, func() {
			for _, w := range wals {
				_ = w.Close()
			}
		}
	}
}

func makeLogs(from uint64, n int, size int) []*hraft.Log {
	data := make([]byte, size)
	logs := make([]*hraft.Log, n)
	for i := range logs {
		logs[i] = &hraft.Log{Index: from + uint64(i), Term: 1, Type: hraft.LogCommand, Data: data, AppendedAt: time.Now()}
	}
	return logs
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// BenchmarkLogStoreAppend measures StoreLogs: each of `replicas` goroutines owns
// one replica's store and appends batches sequentially, as a Raft leader or
// follower does, so replicas contend only through whatever the store shares.
func BenchmarkLogStoreAppend(b *testing.B) {
	for _, c := range []struct{ replicas, entry, batch int }{
		{1, 256, 1},
		{16, 256, 1},
		{16, 256, 8},
		{16, 4096, 1},
	} {
		for _, v := range storeVariants {
			name := fmt.Sprintf("replicas=%d/entry=%dB/batch=%d/%s", c.replicas, c.entry, c.batch, v.name)
			b.Run(name, func(b *testing.B) {
				stores, closeAll := v.open(b, b.TempDir(), c.replicas)
				defer closeAll()

				// One warm-up append per replica creates its first segment/keys.
				next := make([]uint64, c.replicas)
				for i, s := range stores {
					require.NoError(b, s.StoreLogs(makeLogs(1, c.batch, c.entry)))
					next[i] = uint64(c.batch) + 1
				}

				lat := make([][]time.Duration, c.replicas)
				perReplica := max(b.N/c.replicas, 1)
				var wg sync.WaitGroup
				b.ReportAllocs()
				b.ResetTimer()
				cpu0 := cpuTime()
				for i := range stores {
					wg.Add(1)
					go func() {
						defer wg.Done()
						lat[i] = make([]time.Duration, 0, perReplica)
						for n := 0; n < perReplica; n++ {
							logs := makeLogs(next[i], c.batch, c.entry)
							t := time.Now()
							if err := stores[i].StoreLogs(logs); err != nil {
								panic(err)
							}
							lat[i] = append(lat[i], time.Since(t))
							next[i] += uint64(c.batch)
						}
					}()
				}
				wg.Wait()
				cpu := cpuTime() - cpu0
				b.StopTimer()

				total := perReplica * c.replicas
				b.ReportMetric(float64(cpu.Microseconds())/float64(total), "cpu-us/append")
				b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(total), "wall-us/append")
				var all []time.Duration
				for _, l := range lat {
					all = append(all, l...)
				}
				sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
				b.ReportMetric(float64(all[len(all)/2].Microseconds()), "p50-us")
				b.ReportMetric(float64(all[len(all)*99/100].Microseconds()), "p99-us")
				b.ReportMetric(float64(total)/b.Elapsed().Seconds(), "appends/s")
			})
		}
	}
}

// BenchmarkLogStoreGetLog measures the read of a log entry by index — what a
// leader does for every AppendEntries it builds (previous entry, plus entries
// to ship) — on the hot tail of the log and on a random older entry.
func BenchmarkLogStoreGetLog(b *testing.B) {
	const preload = 4000
	for _, pattern := range []string{"tail", "random"} {
		for _, v := range storeVariants {
			b.Run(pattern+"/"+v.name, func(b *testing.B) {
				stores, closeAll := v.open(b, b.TempDir(), 1)
				defer closeAll()
				s := stores[0]
				for from := uint64(1); from <= preload; from += 100 {
					require.NoError(b, s.StoreLogs(makeLogs(from, 100, 256)))
				}

				var log hraft.Log
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					idx := uint64(preload - i%16)
					if pattern == "random" {
						idx = uint64(1 + (i*7919)%preload)
					}
					if err := s.GetLog(idx, &log); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func fdCount() int {
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	return len(ents)
}

func rssMiB() float64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			f := strings.Fields(line)
			kb, _ := strconv.ParseFloat(f[1], 64)
			return kb / 1024
		}
	}
	return -1
}

// diskUsage returns (allocated, apparent) bytes under dir. Preallocated but
// unwritten space counts as allocated.
func diskUsage(dir string) (allocated, apparent int64) {
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		apparent += info.Size()
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			allocated += int64(st.Blocks) * 512
		}
		return nil
	})
	return
}

// TestLogStoreFootprint opens many replicas' stores, as a node hosting many
// shards does, and reports what an idle node pays: disk, memory, descriptors,
// goroutines, open time and idle CPU.
func TestLogStoreFootprint(t *testing.T) {
	if os.Getenv("LOGSTORE_FOOTPRINT") == "" {
		t.Skip("manual: set LOGSTORE_FOOTPRINT=1")
	}
	replicas := 72
	if v := os.Getenv("LOGSTORE_FOOTPRINT_REPLICAS"); v != "" {
		replicas, _ = strconv.Atoi(v)
	}
	idle := 10 * time.Second

	for _, v := range storeVariants {
		t.Run(v.name, func(t *testing.T) {
			if v.name == "badger-per-replica" && replicas > 24 && os.Getenv("LOGSTORE_FOOTPRINT_PER_REPLICA_ALL") == "" {
				t.Skipf("each Badger instance reserves ~100+ MiB of memory; set LOGSTORE_FOOTPRINT_REPLICAS<=24 for it")
			}
			runtime.GC()
			fd0, rss0, g0 := fdCount(), rssMiB(), runtime.NumGoroutine()
			var ms0 runtime.MemStats
			runtime.ReadMemStats(&ms0)

			root := t.TempDir()
			t0 := time.Now()
			stores, closeAll := v.open(t, root, replicas)
			opened := time.Since(t0)
			for _, s := range stores {
				require.NoError(t, s.StoreLogs(makeLogs(1, 10, 256)))
			}

			runtime.GC()
			time.Sleep(2 * time.Second)
			cpu0 := cpuTime()
			time.Sleep(idle)
			idleCPU := cpuTime() - cpu0

			runtime.GC()
			var ms1 runtime.MemStats
			runtime.ReadMemStats(&ms1)
			alloc, apparent := diskUsage(root)
			t.Logf("FOOTPRINT %-20s replicas=%d open=%v fds=+%d goroutines=+%d heap=%.0fMiB rss=+%.0fMiB disk(alloc)=%.0fMiB disk(apparent)=%.0fMiB idle-cpu=%.1fms/s",
				v.name, replicas, opened.Round(time.Millisecond), fdCount()-fd0, runtime.NumGoroutine()-g0,
				float64(ms1.HeapInuse-ms0.HeapInuse)/(1<<20), rssMiB()-rss0,
				float64(alloc)/(1<<20), float64(apparent)/(1<<20),
				float64(idleCPU.Microseconds())/1000/idle.Seconds())
			closeAll()
		})
	}
}
