package nodelifecycle

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft-wal/types"
	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/internal/integration_test/powerlossfs"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
	"github.com/evrblk/monstera/internal/raft"
	"github.com/evrblk/monstera/transport"
)

// playgroundUpdate and playgroundKey encode the requests of the playground core:
// an 8-byte big-endian key, followed by the value for an update.
func playgroundUpdate(key uint64, value string) []byte {
	b := make([]byte, 8, 8+len(value))
	binary.BigEndian.PutUint64(b, key)
	return append(b, value...)
}

func playgroundKey(key uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, key)
	return b
}

// TestRaftWalClusterSurvivesPowerLoss pulls the plug on a whole cluster whose Raft
// logs are raft-wal, while writers are busy, and checks that every update the
// cluster acknowledged is still there when it comes back.
//
// The core is the playground's in-memory one, whose state lives only in RAM and is
// rebuilt from the Raft log on start. What the restarted replicas hold is therefore
// exactly what their logs kept: an acknowledged update lost from the logs of a
// quorum would be lost for good. Every node's WAL lives on one powerlossfs, so the
// power goes out everywhere at once, with writes in flight: some of them synced,
// some not, and, depending on the mode, the unsynced ones dropped, kept in part, or
// torn.
//
// The power goes out at a chosen file operation, not at an arbitrary moment: the
// window between a WAL's write and its sync is microseconds wide, and a plug
// pulled at random almost never lands in it. Two moments are used: just before a
// sync completes, which leaves the write before it unsynced, and just after one.
func TestRaftWalClusterSurvivesPowerLoss(t *testing.T) {
	for _, mode := range []powerlossfs.Mode{powerlossfs.Drop, powerlossfs.Prefix, powerlossfs.Torn} {
		for _, beforeSync := range []bool{true, false} {
			name := "after a sync"
			if beforeSync {
				name = "before a sync"
			}
			t.Run(fmt.Sprintf("%s/%s", mode, name), func(t *testing.T) {
				unsynced := testRaftWalClusterPowerLoss(t, mode, beforeSync)
				if beforeSync {
					require.Positive(t, unsynced, "the power went out before a sync, so a write must have been left unsynced")
				}
			})
		}
	}
}

// testRaftWalClusterPowerLoss runs one cluster power loss and returns how many
// unsynced writes the power loss found in flight.
func testRaftWalClusterPowerLoss(t *testing.T, mode powerlossfs.Mode, beforeSync bool) (unsyncedWrites int) {
	fs := powerlossfs.New()
	// The default segment size: a workload this small never fills a segment, so no
	// segment is sealed (see internal/raft's tests for that, with segments of 2 KiB).
	t.Cleanup(raft.SetWalTestHook(func(string) (types.VFS, int) { return fs, 0 }))

	c := newRestartCluster(t, func(string) (monstera.ApplicationCoreDescriptors, func()) {
		return testcore.InMemoryPlaygroundDescriptors(), func() {}
	})
	c.nodeConfig.RaftStore = monstera.RaftStoreRaftWal
	c.start()

	update := func(node string, key uint64, value string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := c.nodes[node].Update(ctx, &transport.UpdateRequest{
			ApplicationName: "Core", ShardId: c.shardId, Payload: playgroundUpdate(key, value),
		})
		return err
	}

	// Writers: every update that returns without an error is acknowledged.
	var (
		mu    sync.Mutex
		acked = map[uint64]string{}
		next  atomic.Uint64
		stop  = make(chan struct{})
		wg    sync.WaitGroup
	)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(node string) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				key := next.Add(1)
				value := fmt.Sprintf("value-%d", key)
				if err := update(node, key, value); err != nil {
					return
				}
				mu.Lock()
				acked[key] = value
				mu.Unlock()
			}
		}(c.nodeIds[w%len(c.nodeIds)])
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(acked) >= 60
	}, 30*time.Second, 20*time.Millisecond, "the writers made no progress")

	// The plug is pulled with the writers running, a few file operations from now:
	// from there every write the logs try to make fails, and nothing more is
	// acknowledged.
	if beforeSync {
		fs.CrashAtNextSync()
	} else {
		// A few operations on, with the last one taking effect: a sync that completes
		// just as the power goes out, or a write that reached the cache.
		fs.CrashAfterOps(fs.Ops()+5, true)
	}
	require.Eventually(t, fs.Dead, 30*time.Second, 5*time.Millisecond, "the power never went out")
	close(stop)
	// The writers are released by the nodes going down, not by their own deadlines:
	// an update waits for its entry to commit, and with every disk dead the leader,
	// which keeps its leadership (heartbeats need no disk), never can.
	c.stop()
	wg.Wait()
	report := fs.PowerLoss(mode, 20260101)

	mu.Lock()
	want := make(map[uint64]string, len(acked))
	for k, v := range acked {
		want[k] = v
	}
	mu.Unlock()
	t.Logf("%d acknowledged updates; the power loss left %d unsynced writes in flight: %d kept, %d dropped, %d garbled; %d files lost",
		len(want), report.UnsyncedWrites, report.FragmentsKept, report.FragmentsDropped, report.FragmentsGarbled, report.FilesLost)
	require.Greater(t, fs.Ops(), len(want), "the WALs did not go through the power-loss file system")

	c.start()

	// Every acknowledged update is in every replica (the followers catch up).
	missing := func() []string {
		var out []string
		for _, id := range c.nodeIds {
			for key, value := range want {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				resp, err := c.nodes[id].Read(ctx, &transport.ReadRequest{
					ApplicationName: "Core", ShardId: c.shardId, AllowReadFromFollowers: true, Payload: playgroundKey(key),
				})
				cancel()
				if err != nil || string(resp.Payload) != value {
					out = append(out, fmt.Sprintf("%s: key %d (err %v)", id, key, err))
				}
			}
		}
		return out
	}
	var lost []string
	require.Eventually(t, func() bool {
		lost = missing()
		return len(lost) == 0
	}, 60*time.Second, 500*time.Millisecond, "acknowledged updates are missing after the power loss: %d, for example %v", len(lost), lost[:min(len(lost), 3)])

	// And the cluster takes writes again.
	require.Eventually(t, func() bool {
		return update("node_1", 1<<40, "after the power loss") == nil
	}, 30*time.Second, 200*time.Millisecond, "the restarted cluster takes no writes")
	return report.UnsyncedWrites
}
