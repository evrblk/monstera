# Monstera Architecture (agent notes)

Dense orientation for working on deep features. Pair with `docs/` (user-facing). Verify specifics against
code before relying on them.

## What Monstera is

A framework for stateful Go services: you write in-memory/embedded-DB state machines
("application cores"); Monstera handles Raft replication, sharding, snapshots. Cores are
FSMs behind hashicorp/raft. Updates are replicated then applied sequentially (serializable);
reads bypass Raft and hit the core directly (concurrent), optionally on followers.

## Two planes

- **Data plane** (`transport.DataPlane`) — hot path, **nodeId-addressed**, needs cluster config to
  resolve nodeId→address: `Read`, `Update`, `ListReplicaStates`, `RaftMessage`.
- **Admin plane** (`transport.AdminPlane`) — control path, **raw-address-addressed**, config-free
  (breaks the config chicken-and-egg for provisioning): `Bootstrap`, `Get/UpdateClusterConfig`,
  `ListReplicaStates`, `ListReplicaSnapshots`, `TriggerSnapshot`, `LeadershipTransfer`, `SplitCutoff`.
- Both are served by one gRPC service (`MonsteraApi`) on one listener; the split is client-side.

## Request path (top → bottom)

app code → generated `<Stub>MonsteraStub` (`rpc/codegen`) → `monstera.Client` (`client.go`)
→ `transport.DataPlane` (`transport/grpc` or `transport/local`) → `Node` (`node.go`)
→ `replica` (`replica.go`) → `internal/raft.Raft` → hashicorp/raft → `fsmAdapter` →
`appCoreAdapter` → user `ApplicationCore` (`core.go`).

Admin path: CLI / `control.Executor` → `transport.AdminPlane` (`transport/grpc/admin.go`) →
`Node.Bootstrap/UpdateClusterConfig/LeadershipTransfer/...`.

## Key files

- `client.go` — `Client`: shard-key routing, leader-first replica ordering (from `replicaStates`
  cached by a background loop polling `DataPlane.ListReplicaStates` per node), retry across
  replicas/nodes. `NewMonsteraClient(provider ClusterConfigProvider, trans transport.DataPlane, cfg
  ClientConfig)`; `Start(ctx)` wires `provider.Watch(onConfig)` — each newer config is swapped in and
  pushed into the data plane via `transport.ClusterConfigConsumer.SetClusterConfig`. Public API is
  shard-key based: `Read/Update(ctx, appName, shardKey, ...)`, `ReadShard/UpdateShard(...shardId...)`.
  **Zone-aware follower reads:** `ClientConfig.Zone` (a property of the process, so it lives on the
  `Client` shared by all generated stubs — stubs and codegen know nothing about zones). For a read with
  `allowReadFromFollowers`, `orderFollowerReadReplicas` puts replicas on nodes whose `zone` label equals
  `Zone` first (shuffled), then all others (shuffled); a preference, never a filter. A follower-allowed
  read moves to the next replica on ANY error (a node up but not READY answers `Unknown`; with a
  deterministic first pick that would fail every read of its zone) and, when the context has a deadline,
  gives each attempt an equal share of the time left (`readAttemptContext`), so a blackholed node cannot
  eat the whole deadline. If all fail: `ErrAllReplicasFailed` wrapping the last error. Empty `Zone` = plain
  shuffle. Updates and leader-only reads stay leader-first and unchanged (only dead/transient errors move on). `onConfig` warns if no node carries the client's zone (typo guard).
- `config_provider.go` — `ClusterConfigProvider` (`Latest`, `Watch`, `Start`, `Stop`).
  `StaticClusterConfigProvider`; `PollingClusterConfigProvider(discovery, admin, opts)` polls
  `AdminPlane.GetClusterConfig` on candidate addresses (discovery ∪ nodes of held config) and adopts
  the **highest Version** (monotonic → correct mid-rollout). Used by clients, not by `Node`.
- `node_discovery.go` — `NodeDiscovery.Endpoints(ctx)`: seed addresses to ask for config ("who to
  ask", vs provider's "what they say"). `Static`, `File` (one host:port per line), `SRV` (DNS).
- `node.go` — `Node`: hosts replicas, `Read`/`Update` routing + leader forwarding, lifecycle +
  provisioning + reconciliation (see below). `replicaForShard` resolves the local replica by shard key
  against the node's OWN config (correct under config-version skew), else by shard id.
- `router.go` — `Router` (also indexes node zones, unexported: `nodeZone(nodeId)`, `hasZone(zone)`): immutable, index-backed routing view built from a `cluster.Config`
  (`NewRouter`); safe for concurrent reads, swapped wholesale on config change.
  `FindShardByShardKey(app, cluster.ShardKey)` binary-searches its own sorted uint32 index of the
  routable (active|splitting) shards — routing does not depend on the config's slice order.
  `GetShard/GetReplica/GetNode` are map lookups; `ListRoutableShards` is the fanout target list.
- `cluster/shardkey.go` — `ShardKey` (uint32): the shard key type used everywhere (routing, stubs,
  transport). Every value is valid; shard bounds are ShardKeys too (`fixed32` in the proto;
  `Shard.LowerKey/UpperKey/ContainsKey`). `Bytes()`/`ShardKeyFromBytes` convert to/from the canonical
  4-byte big-endian encoding (sorts identically) used for JSON hex bounds, derived shard ids, and
  row-range scans in persisted cores. "No key" (direct-shard requests) is an explicit flag, never a
  sentinel value.
- `replica.go` — `replica` wraps `raft.Raft` + `appCoreAdapter`; membership passthroughs
  (`AddVoter/RemoveServer/GetConfiguration/Bootstrap/LeadershipTransfer`). `coreMu` (RWMutex) guards
  core `Read` (RLock) vs `Restore` and `Close` (Lock); `Apply`/`Snapshot` run on raft's single FSM thread.
  `phase` (atomic `cluster.ShardState`) replaced the old `splitting` bool: `update(phase, …)` stamps
  routing from the phase it is given, `Update` loads it once. `removed` is an atomic the worker gate
  re-reads. `readLocal` = the worker read path (see Shard workers).
- `worker.go`, `worker_standalone.go`, `replica_workers.go` — the thin root side of shard workers (see the
  Shard workers section): the public contract (`ShardWorker`, `WorkerHost`, `WorkerPlacement`,
  `ShardWorkerSpec`, `ShardWorkerSource`, `RunEvery`; `StopCause` and the four errors are re-exports of
  `internal/shardworker`), `StandaloneWorkers`/`StandaloneShard` (wrapper for generated code), and
  `replicaWorkerBackend` (adapts a `replica` to `shardworker.Backend`). Everything else lives in
  `internal/shardworker`.
- `core.go` — `ApplicationCore` interface: `Read([]byte)`, `Update(index, []byte)`, `AppliedIndex`,
  `Snapshot`, `Restore`, `Close`.
  `ApplicationCoreDescriptor{CoreFactoryFunc, CoreType}`; `CoreType` (InMemory | PersistedShared |
  PersistedExclusive, zero value rejected) derives restore-on-start and the split seeding mechanism.
- `cluster/config.go` — `Config`: apps→shards→replicas + nodes. Shards have a `State`
  (active | inactive | splitting | activating; the zero value is invalid and rejected by `Validate`).
  `GetShard/GetReplica/GetNode`, `Validate`,
  `ValidateTransition`, builders (`CreateShard/Replica/Node/Application`, `AddReplica` with
  caller-supplied id), `IncrementVersion`, `Hash()` (SHA-256 of proto), JSON round-trip with hex bounds
  (`ShortenBounds`, `MarshalJSON`). `WriteConfigToFile` is **atomic** (temp+fsync+rename).
  `KeyspacePerApplication = 1<<32`.
  `Metadata` is otherwise opaque to Monstera, with one interpreted key: node metadata `zone`
  (`MetadataKeyZone`, `Node.Zone()`, `Config.SetNodeZone`; `Validate` rejects an empty value). It is a node
  attribute, never a replica one (a replica never leaves its node); only clients consume it, so
  `ValidateTransition` has no rule for it.
- `control/` — declarative reconfiguration sequences (see below): `sequence.go` (types + JSON
  load/save), `planner.go` (`PlanAddNode`, `PlanSetNodeZone`, `PlanMoveShard`, `PlanSplitShard`),
  `fold.go` (re-derive per-step configs from pinned base), `executor.go`, `gates.go`.
- `store/badger.go` — `BadgerStore` (the Badger wrapper used by cores and by the Badger Raft store types).
  `BatchUpdate` = WriteBatch+Flush. `NewBadgerStore(DefaultOptions(dir).WithSyncWrites(bool))`.
- `internal/raft/` — `raft.go` (Raft wrapper: Apply timeout, leader lookup (`GetRaftLeader`,
  `WaitForNewLeader`), `GetRaftStats() RaftStats` (term/log/commit/applied indexes, LastContact),
  `leadership.go` (`CurrentTerm`, `LeadershipSignal`, `Barrier(ctx, …)` with its own bounded wait,
  `caughtup.go` (`CaughtUp`: follower catch-up for replica workers, see Shard workers),
  `Enqueue`/`PendingUpdate.Wait` = `Update` split into enqueue + wait; the Apply timeout bounds only
  enqueueing, never the commit; exported sentinel errors so nobody imports hashicorp types),
  membership (`Bootstrap/AddVoter/RemoveServer/GetConfiguration`), snapshot install streaming via
  `snapshotSession` + `io.Pipe`), `store.go` (`HraftBadgerStore` implements hraft `LogStore`+`StableStore`
  over its store, keyed by `[]byte(replicaId)` prefix in both Badger layouts; caches first/last index),
  `stores.go` (`StoreType` = `NodeConfig.RaftStore`: `StoreBadgerPerNode` (zero value, default: one Badger in
  `raft/`), `StoreBadgerPerReplica` (a Badger per replica in `raft/<replicaId>/`), `StoreInMemory` (the in-memory
  Badger of `StoreBadgerPerNode`, nothing on disk, tests/debug only), `StoreRaftWal` (a
  hashicorp/raft-wal per replica in `raft/<replicaId>/`, 4 MiB segments, fronted by an hraft `LogCache` of 64
  entries: a WAL read is a `pread` and hraft reads entries for every AppendEntries it builds; no in-memory
  mode). `Stores` hands out one `ReplicaStore{Log, Stable}` per replica, cached, so the dormant replica's
  `Seeder`, its `CutoffMarker` and the Raft promoting it share one instance (a WAL cannot be opened twice); hraft is
  handed `Log` and `Stable` as they are so `MonotonicLogStore` (raft-wal) is seen. `Drop` deletes the prefix, or
  closes + removes the dir; `OpenStores` refuses a `raft/` dir holding another type's state since replicas would
  start with empty logs. raft-wal differences handled: `GetUint64` of a missing key returns 0 with no error,
  `GetLog` below `FirstIndex` can still return data after a head truncation (so `getLogEntry` checks bounds), no
  log gaps and no rewriting an index (the seeder enforces contiguity and `Seeder.AppendEntries` skips indexes it
  already holds, which keeps re-appends idempotent), `wal.Open` needs the dir to exist and leaks its locked
  BoltDB meta file when it fails (so `openWal` owns the `metadb.BoltMetaDB` and closes it, else a retry blocks for
  ever under `Node.mu`), and v0.5.0 cannot append after a power loss during a segment seal: its `recoverTail`
  keeps a stale index offset after rewinding a torn seal, and `wal.Open` never completes the rotation of a
  recovered sealed tail. Power-loss tests: `internal/integration_test/powerlossfs` (a raft-wal `types.VFS` that
  models what a power loss keeps: synced bytes always, a file's creation only after its first sync, unsynced bytes
  dropped/prefix/torn per 512-byte sector), `SetWalTestHook` (the seam that swaps a replica's WAL file system),
  `internal/raft/wal_powerloss_test.go` (every file operation of a rotating, truncating workload, random points,
  a lying-disk negative control, crash during first open) and `nodelifecycle/raft_wal_powerloss_test.go` (a
  3-node cluster under write load; the in-memory core is rebuilt from the log, so it measures the log), `timeouts.go`
  (`Timeouts{Election, Heartbeat, Commit}` = `NodeConfig.Raft*Timeout`, defaults 2s/2s/250ms, validated with
  `hraft.ValidateConfig`; `LeaderLease` = `NodeConfig.RaftLeaderLeaseTimeout`, zero means 500ms or `Heartbeat` if
  shorter because hraft rejects a lease longer than the heartbeat timeout, so `DefaultMonsteraNodeConfig` leaves it
  zero; a leader that lost its quorum keeps serving leader reads, which are not checked against a quorum, until its
  next lease check),
  `transport.go` (adapts `transport.DataPlane` → hraft transport; AppendEntries pipeline with inflight cap 20),
  `codec.go`/`pbconv.go`, `metrics.go` (Raft-layer Prometheus metrics + `Collectors()`).
  **Fully encapsulates `hashicorp/raft`:** nothing outside this package imports it. Cross-boundary types
  are monstera-owned (`RaftServer`, `SnapshotMetadata`, `RaftStats`, `RaftState`, `AppCore`/
  `AppCoreSnapshot`), so swapping the Raft lib is contained here — keep it that way.
- `internal/shardworker/` — the shard worker machinery, with no dependency on `Node`, `NodeConfig` or the
  core adapter: `supervisor.go` (`Set`, `workerSupervisor`, `workerInstance`, `workerHost`/gate, `Backend`,
  `Runtime`/`Config`, `PokeAll`/`StopAll`), `runevery.go` (`RunEvery`, clock, run info), `standalone.go`
  (runner for deployments without Raft), `metrics.go`, `types.go` (`Worker`, `Host`, `Spec`, `StopCause`,
  errors). It declares its own `Worker`/`Host` interfaces because it cannot import the root package; they
  must keep the method sets of `ShardWorker`/`WorkerHost` (compile-time assertions in `worker.go`). Keep
  new machinery here, not in the root.
- `rpc/` — generic wire envelope `Request{MethodNumber,Data,Now}` / `Response{Data,Error}`,
  `Error`/`ErrorCode`, `ErrorToGRPC`. `rpc/api.go` has generic wrappers `ReadRequest[T]`,
  `ReadResponse[T]`, `UpdateRequest[T]`, `Update/ReadUnshardedRequest[T]`.
- `rpc/codegen/` — codegen from `monstera.yaml`.
- `cmd/monstera` — CLI: `code generate` (codegen; the old top-level `generate` command is gone) and
  `cluster {bootstrap-node, bootstrap-nodes, add-node, set-node-zone, move-shard, split-shard, get-config}`
  (`commands/cluster.go`, drives the admin plane / `control` sequences; `add-node`/`set-node-zone`/`move-shard`/
  `split-shard` are plan+execute fused, resumable via `--sequence` checkpoint file).
- `transport/transport.go` — `DataPlane` + `AdminPlane` interfaces (former single `Transport`),
  `ClusterConfigConsumer` (optional data-plane capability), and DTOs: `ReadRequest` carries
  ApplicationName, ShardId, ShardKey+HasShardKey (`cluster.ShardKey`; on the wire an
  `optional fixed32`, presence = HasShardKey), Payload, Hops, AllowReadFromFollowers; `UpdateRequest`
  the same minus AllowReadFromFollowers; neither carries ReplicaId. `ReplicaState{ReplicaId, RaftState, Stats,
  Seeding, SeededIndex, Frozen, Workers[]}` (`WorkerState`: name, running, disabled, blocked, since, restarts,
  consecutive failures, last error).
- `transport/grpc/` — `dataplane.go`: `DataPlaneClient` (implements DataPlane + ClusterConfigConsumer;
  holds config under `configMu`, conn pool, per-node persistent bidi `raftMessageStream` with
  message-id→channel correlation; `SetClusterConfig` drops conns/streams of removed nodes). `admin.go`:
  `AdminClient` (address-keyed pool, unary calls, no config). `server.go`: `GrpcServer` serves both
  planes; `RaftMessage` handler is the server side of the bidi stream. `pool.go`: generic
  `GrpcClientPool[T]`. The registered "proto" codec is a pooled `encoding.CodecV2` over the vtproto marshalers
  (`vtproto.go`); keep it a CodecV2, the legacy `[]byte` interface costs an allocation per marshal and a copy
  per unmarshal.
- `transport/local/` — `LocalTransport` implements **both** planes in-memory over registered `*Node`s;
  admin "address" == nodeId.

## Node lifecycle & provisioning (node.go)

- States: `INITIAL → {UNPROVISIONED | READY} → STOPPED`; `UNPROVISIONED → READY` via `Bootstrap`.
  `UNPROVISIONED` = started with no applied config; serves only admin Bootstrap + status.
- On-disk layout (see `docs/directory-layout.md`): `config/node.json` (identity `{node_id, version}`),
  `config/cluster.json` (applied config, atomically rewritten), `raft/` (log+stable store per
  `NodeConfig.RaftStore`: one shared Badger, or `raft/<replicaId>/` Badgers or raft-wal logs),
  `snapshots/<replicaId>/`, `cores/` (convention).
- `Bootstrap(ctx, nodeId, config)`: rejects a different nodeId once provisioned; same/empty id is a
  no-op success (does NOT downgrade applied config). Write order matters: `cluster.json` first, then
  `node.json` as the **commit marker** — a crash in between leaves the node re-bootstrappable; an
  orphan `cluster.json` without identity is ignored on start.
- Identity is immutable once set; `NewNode` reads it and loads the applied config (must exist if
  identity does).

## Dynamic reconfiguration (implemented)

- `Node.UpdateClusterConfig(ctx, new)`: `Validate` → under `mu`: `ValidateTransition(old,new)` →
  atomic persist → swap → `reconcileReplicasLocked` → `bootstrapShards` → unlock →
  `refreshTransportConfig` → `reconcileRaftMembership` → version gauge.
- `reconcileReplicasLocked` (holds `mu`): creates replicas newly assigned to this node (NOT
  raft-bootstrapped — they join when the leader adds them as voter); removes unassigned ones:
  `Close` + `raftStores.Drop(replicaId)` (`DeletePrefix` in the shared layout, close + `RemoveAll` of
  the replica's dir in the per-replica one) + delete snapshot dir. Delete-last is safe because replica ids
  are never reused, and `Close` has already shut Raft down, so nothing writes to the store being dropped.
  Per-replica stores are opened lazily in `reconcileReplicasLocked`/`promoteSeededChildren` (and for dormant
  replicas), closed by `Drop` and by `Node.Stop` after replicas close.
- `bootstrapShards` (holds `mu`): only the shard's FIRST replica's node bootstraps the Raft group
  (deterministic), and only if not already bootstrapped.
- `reconcileRaftMembership` (no `mu` during RPCs): on shards this node **leads**, diffs desired member
  set vs `GetConfiguration()`; `AddVoter` missing, `RemoveServer` extra — but never removes self
  (leadership is transferred away first by the control plane). Idempotent; also runs on a background
  ticker (`startReconciler`, `MembershipReconcileInterval`, default 1s), so membership converges even
  without a config push.
- `ValidateTransition` invariants: version strictly increases; no shard removal/re-bounding/re-parenting;
  shard state changes follow the split lifecycle (active→splitting needs ≥2 activating children in the new
  config; splitting→inactive; activating→active; everything else forbidden; no new shard is born active);
  no replica node reassignment; no add+remove of replicas in the same transition; no removing a node that
  still has replicas.

## Shard workers (internal/shardworker)

Per-shard background work **outside the FSM** (not replayed, may use clock/rand/I/O; changes state only by
proposing updates). Two placements (`WorkerPlacement`, `Spec.Placement`): **leader** (default, one instance per
shard on the Raft leader, the only kind that proposes) and **every replica** (read-only observer, see below).
Registered with the core (`With<Core>ShardWorker(name, factory, opts...)`; `monstera.OnEveryReplica()` /
`OnLeader()` set the placement through `WorkerOption`/`ApplyWorkerOptions`; one env type for both, the
registration carries `Placement` into `ShardWorkerSpec`), found by the node through
`ApplicationCore.(ShardWorkerSource)`; cores without workers cost nothing. Public docs: `docs/shard-workers.md`.

- **One supervisor per (replica, worker name)**, level-triggered: every wake-up (leadership signal, config
  apply poke, poll tick) recomputes `desired = node ready ∧ ¬removed ∧ ¬disabled ∧ phase==ACTIVE ∧
  ¬frozen ∧ Leader ∧ term==startTerm` and converges. `Set.watchLeadership` is the single consumer of
  hraft's one-slot `LeaderCh` (wake-up only, never truth) and fans out to supervisors.
- **Every-replica placement** (`PlacementEveryReplica`): `wantCause` skips the Raft state/term block (only
  `RaftState()==Shutdown` stops it, as `replica_failed`), so a failover starts and stops nothing and the instance's
  `startTerm` is unused (0). `warmUp` replaces the Barrier for a replica that does not lead with a wait (idle
  wait at the poll rate, inside `start`, so no spin) for `Backend.CaughtUp()`; a replica that leads at start
  still pays the Barrier. `workerHost.Propose` returns `ErrWorkerReadOnly` first thing on every replica
  (the generated `Updater` goes through it, so it fails after validating; `RunEvery` treats `ErrWorkerReadOnly` as
fatal for the worker: it returns the error, so the supervisor counts an `error` exit and restarts with backoff,
instead of letting a misplaced worker fail tick after tick). No leadership hand-off at the leak cap (it would not bring the
  worker back); the worker is just `Blocked`. `placement` is a label of every `monstera_worker_*` series and
  `WorkerState.Placement`. Worker names are unique per core across both placements (`ValidateSpecs`).
- **`Raft.CaughtUp()`** (`internal/raft/caughtup.go`) is what "caught up" means for a follower, three
  conditions: (1) a leader told this replica a commit index (`leaderCommit`, recorded in the `appendEntries`
  handler from every message that carries one; heartbeats carry none, so hraft's `LastContact` is NOT enough: a
  restarted follower has `commit_index` 0 until a replication message arrives) and its own commit index reached it;
  (2) hraft `AppliedIndex >= CommitIndex`; (3) the FSM itself finished: hraft's applied index is only "handed to the
  FSM goroutine" (its doc says the FSM may lag), so `fsmAdapter.applied` (index of the last command `Apply` returned)
  is compared against the command entries in the log up to the commit index (`stateMachineHasApplied` scans entries
  above `max(fsmApplied, lastSnapshotIndex)`, first command found => not yet). It builds the whole stats map and may
  read the log, so only a worker waiting to start calls it, and it is not re-checked afterwards.
- **Start** = read `State()` then `CurrentTerm()`, `Barrier` (bounded by `WorkerBarrierTimeout`; hraft's
  timeout bounds only enqueueing), read state/term again and require `Leader ∧ term unchanged`; that term
  is `startTerm`. A re-election always bumps the term, so "lost and regained" is caught by the term even
  though `State()` reads Leader both times. The factory runs on the supervisor goroutine (panic-contained).
- **The gate is the only way a worker reaches Raft** (`workerHost.Propose`): take an in-flight slot
  (before any lock), lock-free fast path (ctx/removed), then `gate.RLock` across the checks AND
  the **enqueue only** (never the commit wait): instance closed, removed, `phase` loaded **once**
  and passed to `replica.update` (so the check and the SHARD_WIDE routing stamp cannot disagree), frozen,
  `State()==Leader ∧ CurrentTerm()==startTerm`. `halt()` = `cancel(cause)` then `gate.Lock()` + `closed`:
  after it returns the instance can never start another `hraft.Apply`; only already-enqueued proposals
  land (the splitter already handles those). `halt` can wait up to `WorkerEnqueueTimeout` for a proposer
  stuck in hraft's unbuffered `applyCh`, which is why it never runs under `Node.mu`.
- **Nothing waits for worker code under `Node.mu`**: `reconcileReplicasLocked` only does atomic stores
  (`setPhase`, `markRemoved`) plus a non-blocking `Set.Shutdown` (context cancel);
  the node pokes supervisors after unlocking. A phase change therefore takes effect inside the config apply
  for new proposals; cancel/halt follow asynchronously on the supervisor goroutine.
- **Stuck workers**: `Run` that ignores ctx past `WorkerStopTimeout` is abandoned (goroutine leaks, gate
  closed); at most `MaxLeakedWorkers` abandoned instances per (replica, worker) before the worker cannot run
  on that replica. Only the leader runs workers, so at the cap `awaitStartable` marks the worker `Blocked`
  (visible in `WorkerState`) and `handOffLeadership` asks Raft (`Backend.LeadershipTransfer`) to move
  leadership, in the background, at most once per `10 × StopTimeout`. Stall detection only for workers that ever reported progress (`RunEvery` does; ctx value
  `workerRunInfo` carries progress/tick callbacks so `RunEvery` needs no host handle).
- **Reads**: `ReadLocal(fn)` shares the client read path (`guardedRead`, core logger, flush, metrics). A
  failure/panic in `fn` is fatal as for `Read`, returned as `ErrReplicaFatal` (the replica closes its Raft;
  the worker is not restarted). `fn` must be a single core call: `appCoreAdapter.Close` sets the atomic
  `closed` (later reads get `ErrWorkerHalted` without queuing) then takes `coreMu.Lock()`, waiting for
  in-flight reads for at most `closeWait` (= `WorkerStopTimeout`), after which it closes the core under a
  stuck read (what removal always did before). It must not run under `Node.mu`: `replica.beginClose`
  (workers cancelled, Raft closed, worker reads refused: all quick) runs under the lock, and
  `replica.finishClose` (the bounded wait + `core.Close`) runs in the background, tracked by `Node.closing`
  that `Node.Stop` waits for.
- **Stall model**: only work can hang, so `RunEvery` marks itself idle (`workerRunInfo.idle`) while waiting
  for its next tick and is stall-checked only during a tick. Stopped-but-running instances are bystanders:
  `workerSupervisor.current` gates their metric/status writes, and `metricsClosed` stops any late write from
  recreating series deleted at supervisor exit. Factory panic/nil is the worker's own failure (backoff,
  `restarts`, exit reason `panic`/`error`) and closes that instance's gate.
- **Node**: `Node.workersReady` is an atomic (not `nodeState`, which needs `smu`, held by `Stop` while it
  waits for workers). `Node.Stop`: after `stopSplitters`, before `trans.Close()`: shutdown every set, then
  wait all against one shared deadline. `NodeConfig.Worker*`/`MaxLeakedWorkers`/`DisabledShardWorkers`
  (`core/worker`, `core/*`, `*`; read at node start, reported as `WorkerState.Disabled`); stall timeout
  0 = default, negative = off. There is deliberately no run-time or cluster-wide way to stop a worker.
- **Single-node**: `StandaloneWorkers` runs workers for the nonclustered stub (always leader and ACTIVE),
  serialized with updates through the shard adapter's lock; no supervisor, no gate. Both placements run from `Start`
  to `Stop`; a replica worker's host is read-only here too and `StandaloneShard.ReplicaId` is the shard id.
- Contract for authors: proposals must be idempotent or CAS (two instances overlap briefly during failover;
  `Propose` returns "outcome unknown" when its ctx ends first); captured dependencies (injected clients)
  are NOT fenced by the gate. Workers are stopped while a shard is SPLITTING/ACTIVATING/INACTIVE.
- Tests: `internal/shardworker/*_test.go` (fake `Backend`, manual clock; `placement_test.go` for replica
  workers), `internal/raft/caughtup_test.go`, `worker_core_test.go` (root: replica/adapter side),
  `internal/integration_test/workers/` (3+1 node local cluster; `replica_workers_test.go`),
  `split/workers_test.go`.

## Control plane: sequences (control/)

- Model: a planner pins a base config (`BaseVersion` + `BaseHash`) and emits a `Sequence` of `Step`s,
  each a small individually-safe list of `Mutation`s (`add_node`/`set_node_zone`/`add_replica`/`remove_replica`) plus
  `Gate`s (`config_converged`, `leader_elected`, `replica_caught_up{MaxLagEntries}`) and optional
  `PreActions` (`leadership_transfer`). Sequences never embed configs — each step's target is re-derived
  by folding mutations onto the base (`BuildStepConfig`); all generated ids are frozen at plan time
  (`deterministicReplicaId = sha256(baseHash|shardId|toNodeId)`), so resume is reproducible.
- `PlanAddNode` = 1 step (optional zone label). `PlanSetNodeZone` = 1 step (labels a live node; rejects a
  no-op). The executor tells "node at current/target config" by `Config.Hash` (content; independent of shard
  order), never by version alone: two sequences planned from one stale `--config` both target base+1, so a
  version check would call the second one already applied. Mismatch at the same version = drift error
  ("refresh with `cluster get-config`"). `PlanMoveShard` = 3 steps: add replica on target (gates: leader elected +
  caught up, MaxLag=0) → `bake` (soak `WaitFor`, config unchanged) → remove old replica (pre-action:
  transfer leadership off it). RF is preserved via a transient extra voter. `PlanSplitShard` = 4 steps:
  declare (config +1: parent active→splitting with ≥2 activating children; gates `config_converged` +
  `children_seeded{MaxLag}`) → cutoff (`send_command` `SplitCutoff`, no config change; gate: children
  leaders elected) → flip (config +2: parent splitting→inactive, children activating→active) → `bake`.
  `StepSendCommand`/`ControlCommand` carry the cutoff step.
- `Executor.Run(ctx, seq)`: verify base; per step — drift check (every node at current or target
  version, live `ValidateTransition`), run pre-actions, push target config to every node via
  `AdminPlane.UpdateClusterConfig` (falls back to `Bootstrap` on "not provisioned" — how add-node
  provisions the new node), `awaitConverged` (**≤2 config versions live at once**; full convergence
  before advancing), await gates, checkpoint `SaveSequence` (atomic). Resume = reload base+sequence,
  re-fold to cursor, continue. The executor never calls AddVoter/RemoveServer itself — membership
  deltas are applied node-side by the leader's reconciler.
- Gates poll `AdminPlane.ListReplicaStates`/`GetClusterConfig`; caught-up = follower
  `AppliedIndex+maxLag >= leader CommitIndex` (from `RaftStats`).

## Core invariants

- Keyspace per app = 4 bytes `[0x00000000, 0xffffffff]`. The **active + splitting** shards form a
  contiguous partition (inclusive bounds, no gaps/overlap; `Validate` enforces full coverage). Inactive
  shards may overlap anything; each splitting shard must have ≥2 activating children (`ParentId`) exactly
  covering its range; active/activating shards have no children; inactive shards (retired parents) have
  children. A shard key is a `cluster.ShardKey` (uint32; every value is valid); shard bounds are
  inclusive ShardKeys (`fixed32` in the proto), hex-encoded in config JSON.
- A node hosts **≤1 replica per shard** (`Validate`: a shard's replicas are on distinct nodes).
  So `(node, shardId)` → unique replica; and `shardKey → routable (active/splitting) shard` is unique.
- `Node.replicas` + `Node.clusterConfig` are a **matched pair** under `Node.mu` (RWMutex); they change
  together only in Start/Bootstrap/UpdateClusterConfig (via `reconcileReplicasLocked`). Read/Update
  snapshot both under one RLock, then release before slow work.
- Cores must be **deterministic, side-effect-free, explode on internal errors**. No `time.Now()`/rand
  inside apply; use the request timestamp in `Request.Now` (Unix nanos), stamped client-side by the
  generated rpc stub and opaque to monstera — it rides into the Raft log with the entry, so every replica
  applies the same value. Watch map iteration order.
- **Replay after restart is filtered by the core's durable applied index.** hraft keeps its applied index in
  memory only, and persisted cores are not restored from the snapshot on start
  (`NoSnapshotRestoreOnStart`), so hraft replays the committed log from its last snapshot into cores that already
  hold most of it. `newReplica` reads `ApplicationCore.AppliedIndex()` before the Raft instance exists
  (`appCoreAdapter.appliedFloor`); `appCoreAdapter.Apply` returns `replayedUpdate` for UPDATE entries at or below
  it without calling the core (`monstera_raft_replayed_updates_skipped_total`). Monstera is storage-agnostic here:
  the core must make index and effects durable atomically (honey's `AppliedStore` does it for Badger cores: the
  index rides in the update's own transaction, one transaction per update). Only UPDATE is filtered — NOOP and
  CUTOFF are idempotent framework commands (the CUTOFF freeze is its own durable marker). A frozen replica rejects
  (`splitRejection`) only the UPDATEs *after* its cutoff: the marker is in force from the first apply after a
  restart, while the replay up to the cutoff still has to reach a core that is behind it (an in-memory core rebuilt
  from the snapshot, a persisted core back at an older state after a power loss), so entries at or before the cutoff
  take the normal path and the floor filter. A non-zero index from a core restored from the snapshot on start fails
  `newReplica`. Split seeding of a persisted-exclusive child passes the parent's log index to `core.Update` (a
  seeded child continues the parent's index space), and `copyRange` skips every entry at or below the child core's
  `AppliedIndex()` (read once per batch): the `SetCatchUpIndex` progress is written after a batch, so a crash or a
  failed progress write leaves the core ahead of it. The durability rule is part of the `ApplicationCore`
  `Snapshot`/`Restore` contract: Raft drops the entries a snapshot covers, and after a power loss a persisted core
  may come back at an older state, which replay repairs only from the latest snapshot — so the core must have
  fsynced everything up to the snapshot by the time `ApplicationCoreSnapshot.Write` returns (not in `Snapshot()`,
  which must stay quick), and the restored state by the time `Restore` returns. `honey.Snapshot.Write` and
  `honey.RestoreSnapshot` do it (`BadgerStore.Sync`); the reference cores in `testcore` do too. Covered by
  `nodelifecycle/replay_test.go` (non-idempotent `testcore.CounterCore`, full-cluster restart, with and without a
  snapshot; `testcore.PowerLossCounterCore` over a disk that drops unsynced writes — and a negative control with
  the sync left out), `replica_replay_test.go` (floor, frozen replicas) and `splitter_resume_test.go`.
- Raft log store **must be durable**: `WithSyncWrites(true)`. `internal/raft/stores.go` sets it for every Badger raft
  store (raft-wal syncs every append itself); `store.DefaultOptions` defaults to `false` (footgun for any new
  raft-store caller). Badger's `writeToLSM` syncs the WAL once per request on one goroutine, so with
  `StoreBadgerPerNode` the appends of all replicas of a node are synced one after another.
- Raft timers are `NodeConfig.Raft{Election,Heartbeat,Commit}Timeout`. `CommitTimeout` (default 250ms; hraft's own is 50ms) is the
  period of the no-op AppendEntries every leader sends every follower that only propagates the commit index: it
  dominates idle CPU (~4k RPC/s in a 120-shard cluster at 50ms), and bounds follower-read staleness (2x it) — heartbeats do
  not carry the commit index. Idle CPU is almost entirely message count: ~99% is gRPC I/O and thread wakeups.
- Config `Version` is the cluster-wide monotonic clock: providers adopt highest, transitions must
  increase it, executor convergence and drift checks compare it.

## Read/Update flow (node.go)

1. Client computes shard from key, orders candidate nodes leader-first, sends to a node.
2. Node `replicaForShard` → local replica. Follower-read or leader → serve locally.
3. Else forward to leader's node: `forward` request pinned by `ShardId=r.shardId`, shard key dropped
   (`HasShardKey=false`, so the leader node doesn't re-resolve under a different config version),
   `Hops+1`, guarded by `MaxHops`.
   On `Unavailable`, `WaitForNewLeader` then retry once.
4. **Two intentional retry layers**: client (across nodes; handles unavailability + stale leader) and
   node (precise leader forwarding via live Raft state). The node layer is what you'd drop if switching to etcd/raft.

## RPC / codegen model

- `monstera.yaml`: `go_code.{output_package,core_types_package}`; `cores[].{read,update}_methods[].{name,
  method_number,sharded,allow_read_from_followers}`; `stubs[].{name,cores}`. Run
  `go tool github.com/evrblk/monstera/cmd/monstera code generate` in that dir. Generates:
  `api.go` (core+stub interfaces, per-method type aliases), `adapters.go` (dispatch by `method_number`;
  declares per-core RPC Prometheus metrics + a `RegisterMetrics(prometheus.Registerer)`; the adapter
  constructor takes `...<Core>AdapterOption`), `stubs.go` (`<Stub>MonsteraStub` + `<Stub>NonclusteredStub`,
  the latter with `Start()`/`Stop()` hosting workers), `validation.go` (`<Core>ValidatingCore` — see below),
  `workers.go` (per core: `<Core>WorkerEnv{Shard,Reader,Updater,Logger}`, `<Core>ReaderApi`/`UpdaterApi`,
  `With<Core>ShardWorker(name, factory)`, and the adapter's `ShardWorkers()` = `monstera.ShardWorkerSource`).
- Per method `Foo`: needs `FooRequest`/`FooResponse` proto in `core_types_package`, each implementing
  `encoding.BinaryMarshaler`/`Unmarshaler`; every `*Request` implements `Validate() error`; sharded
  `*Request` also implements `ShardKey() cluster.ShardKey`. These (MarshalBinary + Validate + ShardKey)
  are **user-provided**, NOT generated by monstera — codegen's `request`/`unshardedRequest` interface
  constraints just make the package fail to compile without them. Method numbers are wire-stable; never
  renumber.
- Request validation: every generated `New<Core>CoreAdapter(..., core)` wraps `core` in a generated
  `New<Core>ValidatingCore(core)` before storing it — unconditional, inside the constructor, not at each
  call site, so nothing can construct the adapter around a core that skips validation. `*ValidatingCore`
  implements the same `*CoreApi`; each method calls `Validate()` on the request payload first and, on
  error, returns `ApplicationError: mrpc.NewError(mrpc.InvalidRequest, err.Error())` without calling the
  wrapped core. `<Stub>MonsteraStub` also calls `Validate()` client-side before marshaling — a separate,
  best-effort optimization (skip a wasted round trip), not the safety guarantee. Wrap a bare core in its
  `*ValidatingCore` in core-level unit tests too, so tests exercise `Validate()` like production traffic
  does without changing how the tests call the core.
- Core method signature: `Foo(*FooRequest) (*FooResponse, error)` where the aliases wrap payloads in
  `rpc.ReadRequest[*corepb.FooRequest]` etc. Domain errors go in `Response.ApplicationError` (`rpc.Error`),
  not as Go errors; `nilifyIfEmpty` treats OK/INVALID codes as nil.

## Metrics

- Framework metrics (`monstera_replica_*`, `monstera_raft_*`) live in `metrics.go` (node/replica layer,
  emitted at the `appCoreAdapter` boundary) and `internal/raft/metrics.go` (Raft layer). **All carry a
  `node` label** (node id) plus `{application, shard, replica}` (+ `result`/`reason`/`op` where
  relevant); snapshot metrics funnel through `raft.RecordSnapshot` (ops: persist/restore/install).
  `monstera_raft_replayed_updates_skipped_total` counts restart-replay entries skipped because the core had
  already applied them. Node-level gauges: `monstera_node_ready` (1 iff READY) and `monstera_config_version_number` (applied
  config version — compare across nodes for rollout progress), labeled `{node}` only.
- Worker metrics (`internal/shardworker/metrics.go`, labels `{node, application, shard, replica, worker}`):
  `monstera_worker_{running,exits_total{reason},ticks_total{result},last_success_timestamp_seconds,
  last_progress_timestamp_seconds,leaked_instances,start_duration_seconds,proposals_total{result},
  stop_timeouts_total}`; `reason` values are the `StopCause` strings plus `error|panic|returned`. Gauges
  are deleted when a supervisor exits; counters keep their series.
- Created but **not auto-registered** (plain `prometheus.New*`, not `promauto`), so the caller controls
  the registry. Call `monstera.RegisterMetrics(registerer)` once at startup (pulls in Raft-layer vecs
  via `raft.Collectors()`). Generated code adds its own `RegisterMetrics(registerer)` for the per-core
  RPC metrics — call both.
- Register only in processes that actually host a node/cores (they emit nothing on pure clients like the
  worker/gateway or the nonclustered single-node stub, which calls raw cores, not the instrumented adapters).

## Concurrency map

- `Node.mu` RWMutex → replicas + clusterConfig. `Node.smu` Mutex → nodeState. Reconciler goroutine
  lifecycle via `reconcilerCancel`/`reconcilerDone`.
- `appCoreAdapter.coreMu` RWMutex → core Read/`readLocal` (RLock) vs Restore and Close (Lock).
- Workers: `workerInstance.gate` RWMutex (proposers shared across check+enqueue, `halt` exclusive);
  `workerSupervisor.mu` (status, leaked count; the leaked gauge is published under it); per-instance `mu`
  (exited/abandoned handshake); `replica.phase/removed` atomics (lock-free under `Node.mu`);
  `Node.workersReady` atomic. Lock order: never take the gate or wait for worker code under `Node.mu`.
- `HraftBadgerStore.mu` → first/last index cache (committed only after `BatchUpdate` success).
- `Client.mu` → replicaStates + clusterConfig (refreshed by provider watch + `ListReplicaStates` loop).
- `DataPlaneClient`: `configMu` → clusterConfig; `streamsMu` → per-node raft streams;
  `raftMessageStream.pendingMu` → messageId→chan correlation map. `GrpcClientPool` mutex → conns.

## Open issues / not-yet-implemented

- Events / Pub-Sub bus (`core.Event`, `UpdateResponse.Events`) is API-only, unimplemented.
- Updates are at-least-once (forward/retry can double-apply) — rely on core idempotency. (A restart's log
  replay is a different matter and is NOT left to idempotency: see the applied-index invariant above.)
- Shard split is implemented end to end: shard states +
  validation/transitions + key routing; `internal/raft/seed.go` (`Seeder`, pre-baked start,
  `CutoffMarker`); dormant replicas + per-parent `splitter` (mechanism from `CoreType`; drains,
  finalizes and promotes children at the cutoff) + observability (`ReplicaState.Seeding/SeededIndex/
  Frozen`); shard-key stamping; `CUTOFF` freeze + node-side re-route (delayed, never failed);
  `SplitCutoff` admin RPC; `PlanSplitShard` (declare → cutoff → flip → bake, `children_seeded` gate,
  executor `send_command`) + `cluster split-shard` CLI. Integration tests
  (`internal/integration_test/split`) run per core type (all three playground flavors): live
  cutover (zero failed writes through the cutoff) and node kill/restart mid-seeding (resume from
  durable progress, converge, cut over). Grackle re-key
  (phase 6) is complete: all five cores are `CoreTypePersistedExclusive` with exclusive key
  layouts (no shard key material in record keys) and portable fenestra snapshots
  (primary-entity stream, table-API restore rebuilding indexes) — split-ready. Remaining:
  staggered post-activation child snapshots + `children_snapshotted` gate (before moving split
  children), inactive-parent cleanup (design phase 7).
- Shard workers: split abort (SPLITTING → ACTIVE) is not a legal transition yet (`ValidateTransition`);
  the supervisor would resume the parent's worker on the same level-triggered path. An idle parent after a
  split is declared never reports its children as seeded (`SeededIndex` only advances as parent entries
  are copied, and the executor's `children_seeded` gate compares it to the parent's commit index), so a
  split of a shard with no writes stalls at that gate. Injected (captured) clients are not fenced.
  A core panic inside a worker-proposed update in single-node mode is recovered by the worker runner
  (restart) instead of crashing the process as a client update would.
- gRPC conns are insecure, no dial options/TLS yet. Raft bidi stream is one per node pair
  (potential head-of-line blocking across replicas).

## Build & test

`make build` · `go test -race ./...` · `make lint`.
Fast inner loop: `go test -race ./rpc/... ./cluster/... ./store/... ./internal/raft/... ./control/... ./utils/...`
Integration tests (`internal/integration_test/`): shared fixtures in `testcore/` (the playground KV core
in three flavors — `InMemoryPlaygroundCore`, `SharedPlaygroundCore`, `ExclusivePlaygroundCore`, one per
`CoreType` over one wire/snapshot format — plus NopCore, stub, descriptors; importable non-`_test`
package); `node_stop/` (3-node gRPC cluster, kill a node mid-traffic → failover, ~15s); `admin/`
(bootstrap over the gRPC admin plane); `control/` (add-node & move-shard sequences end-to-end over gRPC);
`nodelifecycle/` (bootstrap idempotency, data-dir layout, restart persistence, replica add/remove
reconcile, replica-state stats); `split/` (per core type: seeding, live cutover, node kill/restart
mid-seeding). Test-only kill support: `GrpcServer.Kill()` (hard stop) + `GrpcCluster.KillNode`/
`StartNodeAt`. Caveat: create `t.TempDir()` data dirs and core stores BEFORE `NewGrpcCluster` —
cleanup is LIFO, and removing a live node's on-disk Badger dir wedges badger's flush loop so
`Close` never returns.
