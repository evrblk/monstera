# Raft Store and Timers

Three groups of `NodeConfig` fields control how a node runs Raft. The defaults work everywhere. They are worth a look
when a cluster is large (many shards per node), when it sits idle most of the time but still uses CPU, or when writes
are limited by the node's disk.

```go
nodeConfig := monstera.DefaultMonsteraNodeConfig
nodeConfig.RaftStore = monstera.RaftStoreRaftWal
nodeConfig.RaftCommitTimeout = 100 * time.Millisecond

node, err := monstera.NewNode(dataDir, applicationDescriptors, nodeConfig, transport)
```

`NewNode` rejects a combination Raft cannot run (for example an election timeout below the heartbeat timeout) with an
error naming the field. A zero or negative duration means the default.

## Timers

| `NodeConfig` field | Default | |
|---|---|---|
| `RaftElectionTimeout` | 2s | How long a follower waits without hearing from a leader before it starts an election. Must not be smaller than `RaftHeartbeatTimeout`. |
| `RaftHeartbeatTimeout` | 2s | How long a follower waits without contact from its leader before it considers the leader lost. The leader sends a heartbeat to each follower ten times as often. |
| `RaftCommitTimeout` | 250ms | How often a leader with nothing to replicate still sends each follower an `AppendEntries`, only so that followers learn the leader's commit index. |
| `RaftLeaderLeaseTimeout` | 500ms, or `RaftHeartbeatTimeout` if that is shorter | How long a leader may go without contact from a quorum of its group before it steps down. It must not exceed `RaftHeartbeatTimeout`, and not be below 5ms. |

The election, heartbeat and commit timers are randomized by Raft to between one and two times their value, so that
replicas do not all fire at once. The leader lease is not: a leader checks it about once per lease.

**Failover time** is set by the election and heartbeat timeouts. After a leader dies, its followers wait at least
`RaftHeartbeatTimeout` before they campaign, so a new leader appears a little over that later. Shorter timeouts fail
over faster, but a leader that is merely slow (a long GC pause, a saturated disk) is more likely to be deposed, which
costs a leadership change. Set both together: lowering only the election timeout below the default heartbeat timeout is
rejected.

**`RaftLeaderLeaseTimeout` bounds a leader that has lost its quorum.** A leader checks, about once per lease, that
a quorum of its group has been in contact within the lease, and steps down if not. Until then it goes on acting as the
leader: it serves reads that do not allow followers (they are answered by whichever replica believes it is the leader,
with no check against the quorum) and accepts updates that cannot commit. A shorter lease ends that sooner. A longer
one makes the leader less likely to step down over a pause that does not cost it its quorum (a long GC, a stalled disk),
and every step-down is a leadership change. The lease must not exceed `RaftHeartbeatTimeout`, so that the old leader
gives up before its followers elect a new one. Left unset it is 500ms, or the heartbeat timeout if that is shorter, so
lowering only the heartbeat timeout works.

**`RaftCommitTimeout` sets the idle message rate.** Every shard's leader sends every follower one message per
`RaftCommitTimeout`, whether or not anything changed. With 120 shards of 3 replicas that is thousands of messages per
second across the cluster, and each one costs a network write, a read, and a handful of thread wakeups on both ends,
even though an idle cluster does nothing else. hashicorp/raft's own default is 50ms. In a test cluster of 5 nodes and
120 shards, going from 50ms to 250ms (the default here) cut the idle CPU of the whole cluster roughly in half. Raising
it further, to 1s, saved only a little more: the heartbeats (one per follower per `RaftHeartbeatTimeout / 10`) and the
rest of the cluster's periodic work remain.

The price is staleness of reads served by followers. After writes stop, a follower learns of the last of them only when
the next such message arrives, up to twice `RaftCommitTimeout` later: half a second with the default. A read allowed
from followers (`Client.Read` with `allowReadFromFollowers`) can therefore miss a write for that long. Things that do
not change:

- Replication of new writes. A leader ships a new entry to its followers immediately, not on this timer, and an update
  is acknowledged once a quorum has stored it.
- Reads served by the leader.
- Failure detection, which is the heartbeat's job.

Lower `RaftCommitTimeout` (down to the 50ms of plain hashicorp/raft, or below) if your application relies on follower
reads being fresher than half a second, and accept the idle CPU that goes with it. Raise it, to 500ms or 1s, for a
cluster with very many shards whose follower reads tolerate more staleness.

## Raft store

`NodeConfig.RaftStore` selects where the Raft log and stable state of every replica live (see
[Directory layout](directory-layout.md) for how each is laid out on disk).

| `RaftStore` | |
|---|---|
| `RaftStoreBadgerPerNode` (default) | A single BadgerDB for all replicas on the node. Lowest memory and file handle use. Badger syncs its write-ahead log once per write request, and does so one request after another, so the Raft log appends of all replicas on a node queue behind each other: a node's rate of appends is bounded by about one over the disk's sync latency, however many replicas it hosts. |
| `RaftStoreBadgerPerReplica` | A BadgerDB per replica. Appends of different replicas no longer wait for each other's syncs. Each instance costs memory (memtables and a block cache, on the order of 90 MiB of heap) and background goroutines, so this is practical for a handful of replicas per node only. |
| `RaftStoreRaftWal` | A [hashicorp/raft-wal](https://github.com/hashicorp/raft-wal) write-ahead log per replica. Every replica syncs independently, appends cost a fraction of the CPU of Badger writes (about a fifth in a micro-benchmark), and an idle replica holds almost nothing open. |
| `RaftStoreInMemory` | `RaftStoreBadgerPerNode` in RAM: nothing in `raft/`, and everything lost when the node stops. For tests and debugging only: a restarted node comes back with empty Raft logs and cannot rejoin its shards. |

Things to know about `RaftStoreRaftWal`:

- Each replica preallocates one 4 MiB segment file as soon as it opens, so a node with 72 replicas reserves about
  290 MiB of disk for its Raft logs before they hold anything.
- The most recent 64 log entries of a replica are cached in memory in front of the WAL, because reading a log entry from
  the WAL costs a system call and Raft reads entries constantly. Without the cache the WAL used more CPU than Badger.
- The README of raft-wal v0.5.0, the version Monstera uses, calls the library experimental (the warning was removed
  on its main branch afterwards). Evaluate it against your own disks and failure tests before relying on it.
- Log entries cannot have gaps. Raft never writes any, and Monstera's shard-split seeding writes contiguous entries.
- **Power loss.** Monstera's tests cut the power at every file operation of workloads that rotate and truncate
  segments, with the bytes that were not yet synced dropped, partly kept or torn, and on whole clusters under write
  load. No acknowledged log entry was ever lost, none came back corrupt, and a batch was never half there. There is
  one defect in raft-wal v0.5.0, though: if the power goes out while the segment a batch has just filled is being
  sealed (a window of a few milliseconds each time a replica's log grows by a segment), recovery finds a sealed tail
  that nothing rotates, and the replica's log refuses every append from then on. Its data is intact; the replica has
  to be removed and added again to rebuild from the others. The README of raft-wal describes recovery that would
  handle this; the code does not do it. Until raft-wal does, prefer the Badger stores where a replica cannot easily be
  rebuilt.

Whatever the choice, Raft requires every append to be synced to disk before it is acknowledged, and all three stores
do that.

**Changing the store of an existing node** is not supported in place: the node refuses to start over another type's
data. Wipe the node's replicas and let them catch up from the other replicas, one node at a time.

**Which one?** Keep the default unless a node hosts many replicas and either its write rate is limited by disk sync
latency (appends of different shards slow each other down), or its CPU is dominated by Raft log writes. Measure with
your own disks: sync latency varies by orders of magnitude between local NVMe and network-attached volumes, and it is
what these stores differ on.
