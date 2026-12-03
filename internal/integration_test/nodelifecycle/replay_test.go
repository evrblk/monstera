package nodelifecycle

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
	"github.com/evrblk/monstera/store"
)

// TestPersistedCoreIsNotReappliedAfterRestart proves that a core whose state
// survives restarts does not see already-applied updates again.
//
// Raft keeps the applied index in memory only, and a persisted core's state is
// not restored from a snapshot on start, so after a restart Raft replays the
// committed log from its last snapshot — or from the very beginning — into a
// core that already holds those updates. CounterCore adds one per update, so
// any update applied twice shows up as a wrong total on that replica.
func TestPersistedCoreIsNotReappliedAfterRestart(t *testing.T) {
	const updatesBeforeRestart = 20

	for _, tc := range []struct {
		name string
		// snapshotAfter is the number of updates after which every replica takes
		// a Raft snapshot; 0 means none, so the whole log is replayed on restart.
		snapshotAfter int
	}{
		{name: "no snapshot, whole log replayed", snapshotAfter: 0},
		{name: "snapshot in the middle, log tail replayed", snapshotAfter: 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Core store dirs outlive the nodes, as on a real machine.
			coreDirs := map[string]string{}
			for _, id := range []string{"node_1", "node_2", "node_3"} {
				coreDirs[id] = filepath.Join(t.TempDir(), "cores")
			}
			c := newRestartCluster(t, func(nodeId string) (monstera.ApplicationCoreDescriptors, func()) {
				s, err := store.NewBadgerStore(store.DefaultOptions(coreDirs[nodeId]))
				require.NoError(t, err)
				return testcore.CounterDescriptors(s), s.Close
			})

			c.start()
			for i := 1; i <= updatesBeforeRestart; i++ {
				require.EqualValues(t, i, c.increment())
				if i == tc.snapshotAfter {
					c.snapshotAll()
				}
			}
			c.requireCounters(updatesBeforeRestart, "replicas did not converge before the restart")
			c.stop()

			// Restart the whole cluster. Raft replays the committed log into
			// every core on its way to the first new commit; the update below is
			// ordered after every replayed entry on every replica.
			c.start()
			require.EqualValues(t, updatesBeforeRestart+1, c.increment(),
				"the restart applied already-applied updates to the leader's persisted core again")
			c.requireCounters(updatesBeforeRestart+1, "a replica's persisted core diverged after the restart")
		})
	}
}

// TestPersistedCoreSurvivesPowerLoss proves the durability rules of
// ApplicationCore.Snapshot and Restore: a persisted core can come back from a
// power loss at an older state than it had, and Raft makes it whole again only
// by replaying the log from the latest snapshot — so the core must have synced
// everything up to that snapshot by the time the snapshot was written.
//
// Every replica takes a snapshot after 12 of 20 updates; the power loss then
// sends each core back to its last sync. A core that syncs when it writes a
// snapshot comes back at (or after) update 12, and the replay brings it to 20. A
// core that never syncs comes back empty and misses the 12 updates the snapshot
// covers.
func TestPersistedCoreSurvivesPowerLoss(t *testing.T) {
	const updates, snapshotAfter = 20, 12

	for _, tc := range []struct {
		name     string
		skipSync bool
		// wantNext is the counter value the first update after the restart
		// returns on the leader.
		wantNext uint64
	}{
		{name: "core syncs when a snapshot is written", skipSync: false, wantNext: updates + 1},
		// The core replays 13..20 on top of nothing: 8 updates, then the new one.
		{name: "core that skips the sync loses the updates the snapshot covers", skipSync: true, wantNext: updates - snapshotAfter + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disks := testcore.NewPowerLossDisks()
			c := newRestartCluster(t, func(string) (monstera.ApplicationCoreDescriptors, func()) {
				return testcore.PowerLossCounterDescriptors(disks, tc.skipSync), func() {}
			})

			c.start()
			for i := 1; i <= updates; i++ {
				require.EqualValues(t, i, c.increment())
				if i == snapshotAfter {
					// Every replica snapshots at the same point of the log.
					c.requireCounters(snapshotAfter, "replicas did not converge before the snapshot")
					c.snapshotAll()
				}
			}
			c.requireCounters(updates, "replicas did not converge before the power loss")
			c.stop()

			disks.PowerLoss()

			c.start()
			require.EqualValues(t, tc.wantNext, c.increment())
			c.requireCounters(tc.wantNext, "the replicas disagree after the restart")
		})
	}
}
