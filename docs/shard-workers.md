# Shard Workers

Application cores are deterministic state machines: they cannot run timers, sweep expired rows, or call other
services. Work that is driven by time rather than by a client request (garbage collection, schedule ticks, retries)
has to come from somewhere else.

A **shard worker** is that somewhere else, running inside the Monstera node. By default one instance of each worker
runs for every shard, on the shard's Raft leader, for exactly as long as that replica leads. It knows the shard's key
range, reads the shard's state directly from the local core, and changes the shard only by proposing updates through
the shard's own Raft group, the same path a client's update takes. A worker can instead be registered to run on
**every replica** of the shard, in which case it only observes its replica ([Where a worker runs](#where-a-worker-runs)).

The alternative is a stateless external worker that calls the cluster through a client (see
[Step 9 of core implementation](/docs/core-implementation.md#step-9-drive-time-based-behavior-with-workers)). A shard
worker removes the second deployable, the network hops, and the "who owns this shard" problem: with two external
worker processes every shard is swept twice, with one a crash stops all background work. It cannot replace work that
needs a cluster-wide view (one scheduler per application rather than per shard); that stays external.

## Writing a worker

A worker is a plain function in the core's package. It receives a generated, typed **env** and returns a
`monstera.ShardWorker`:

```go
// grackle/pkg/locks/worker.go
func NewGCWorker(env *coreapis.GrackleLocksWorkerEnv) monstera.ShardWorker {
    return monstera.RunEvery(5*time.Second, 30*time.Second, func(ctx context.Context) error {
        _, err := env.Updater.RunLocksGarbageCollection(ctx, &corepb.RunLocksGarbageCollectionRequest{
            GcRecordsPageSize: 100,
            MaxVisitedLocks:   1000,
        })
        return err
    })
}
```

`monstera.RunEvery(interval, tickTimeout, fn)` is the common shape. It runs `fn` every `interval` (±10 % jitter,
measured from the end of the previous tick, so ticks never overlap and never burst to catch up), each under a context
bounded by `tickTimeout`. The first tick is delayed by a random time below `interval`, so a node that gains many
leaderships at once does not run all their first ticks at once. An error from `fn` is logged and counted and the loop
continues. For anything else, implement `monstera.ShardWorker` yourself: `Run(ctx)` blocks until `ctx` is cancelled.

### The env

Code generation produces one env type per core (`<Core>WorkerEnv`, in `workers.go`):

| Field | What it is |
|---|---|
| `Shard` | A copy of the shard the worker runs for: its id and immutable key bounds. |
| `Reader` | Typed reads of this replica's core. They run in-process through the same path as a client read (the request is validated, the core gets its per-call logger, metrics are recorded), with no marshaling. |
| `Updater` | Typed updates with the signatures of the client stub minus the shard id. They are validated, marshaled and proposed through the shard's Raft group. A sharded request whose key is outside the shard's bounds is rejected with an error before anything is proposed. |
| `Logger` | The node's diagnostic logger, tagged with application, shard, replica and worker. It is not the core log. |

The env has no client on purpose: it cannot reach another shard. A worker that needs more (a Monstera client for
another core, an HTTP client, configuration) captures it in the function that builds the worker:

```go
// moab/pkg/queues/cron_worker.go
func NewCronWorker(tasks coreapis.MoabClientApi) func(*coreapis.MoabQueuesWorkerEnv) monstera.ShardWorker {
    return func(env *coreapis.MoabQueuesWorkerEnv) monstera.ShardWorker {
        return monstera.RunEvery(5*time.Second, 30*time.Second, func(ctx context.Context) error {
            // env.Reader: local read of this shard's due schedules
            // tasks.Enqueue: an ordinary client call, to whichever shard owns the queue
            // env.Updater: report the result through this shard's Raft group
            return runCronPass(ctx, env, tasks)
        })
    }
}
```

Rules for what a worker captures:

* **Build shared things once, outside the function.** The function runs at every worker start, and a worker is
  stopped and started again on every leadership change, so a function that creates and owns a connection or a client
  churns them on failover.
* **The function must be cheap and must not block or do I/O.** A panic in it counts as a failed start.
* **Captured dependencies are not fenced.** Only `env.Updater` is guarded against stale leadership. A stopped
  worker's captured client can still write to other shards until its in-flight call returns, so pass `ctx` into
  every call and make external effects safe to repeat (see below).
* A client that points back at the same node is fine (the worker is outside the state machine, so there is no
  re-entrancy), but each of its calls costs an apply slot in the target shard like any client call.

### Registering workers

Workers are registered where the core is constructed, by name, with an option generated for each core. A core can have
several workers:

```go
CoreFactoryFunc: func(shard *cluster.Shard, replica *cluster.Replica) monstera.ApplicationCore {
    return coreapis.NewGrackleLocksCoreAdapter(
        replica.NodeId, shard.Id, replica.Id, shard.LowerKey(), shard.UpperKey(),
        locks.NewCore(dataStore, replicaPrefix(replica.Id), shard.LowerKey(), shard.UpperKey()),
        coreapis.WithGrackleLocksShardWorker("gc", locks.NewGCWorker))
},
```

The name (letters, digits, `_` and `-`) identifies the worker in metrics and in `NodeConfig.DisabledShardWorkers`, and
must be unique within the core. A core without registered workers costs nothing. By default a worker runs on the
shard's leader; options after the factory change that ([Where a worker runs](#where-a-worker-runs)).

## Where a worker runs

Every worker has a **placement**, chosen when it is registered. All workers are registered the same way, with the same
option and the same env; an option says where they run. This page says *leader worker* and *replica worker* for a
worker with each placement:

| | On the leader (default) | On every replica (`monstera.OnEveryReplica()`) |
|---|---|---|
| Instances | One per shard, on the Raft leader | One per replica, leader or follower |
| Follows leadership | Yes: starts after a Raft barrier, stops when leadership is lost | No: a failover starts and stops nothing |
| Changes the shard | Yes, through `env.Updater` | No: every `env.Updater` call fails with `monstera.ErrWorkerReadOnly`, and so does `WorkerHost.Propose` |

A worker that runs on every replica is for work that is about *a replica* and not about the shard: refreshing something
node-local from the replica's state, exporting this replica's view, or spreading read-heavy work over every replica
instead of the leader's node.

```go
coreapis.NewGrackleLocksCoreAdapter(..., locks.NewCore(...),
    coreapis.WithGrackleLocksShardWorker("gc", locks.NewGCWorker),                                    // one per shard, on the leader
    coreapis.WithGrackleLocksShardWorker("local-stats", locks.NewLocalStats, monstera.OnEveryReplica())) // one per replica

func NewLocalStats(sink *LocalSink) func(*coreapis.GrackleLocksWorkerEnv) monstera.ShardWorker {
    return func(env *coreapis.GrackleLocksWorkerEnv) monstera.ShardWorker {
        return monstera.RunEvery(10*time.Second, 5*time.Second, func(ctx context.Context) error {
            resp, err := env.Reader.<ReadMethod>(ctx, &corepb.<ReadMethod>Request{})
            if err != nil {
                return err
            }
            sink.Set(env.Shard.Id, env.ReplicaId, resp) // node-local, outside the state machine
            return nil
        })
    }
}
```

`monstera.OnLeader()` says the default out loud, and the last option wins. The env is the same for both placements;
`env.ReplicaId` names the replica an instance runs on.

Rules for a replica worker, where they differ from a leader worker:

* **It never changes the shard.** A write that works on the leader and fails elsewhere would pass every single-node test
  and break in production, so `env.Updater` fails the same way everywhere, on the leader's replica too, and in single
  node mode. A worker built on `RunEvery` that tries it is ended with the error and restarted with backoff, not left
  failing tick after tick: a worker that was put on every replica by mistake shows up as restarts and a last error in
  its replica state. Work that needs both a per-replica pass and a write is two workers, one on every replica for the
  pass and one on the leader for the write. A per-replica fact that must reach the shard's state can go through a
  captured client, which has client semantics and is not fenced (see [Writing a worker](#writing-a-worker)).
* **Many instances run at once, by design.** They never coordinate. An effect outside the shard (a file, a metric, a
  call to another service) happens once per replica per tick, so key it by `env.ReplicaId` or make it safe to repeat.
* **Reads are follower reads.** On a follower the local state trails the leader, like a read with
  `allow_read_from_followers`. Treat what a read returns as a hint, and never infer absence from one read ("this row is
  not in my copy, so delete it elsewhere") without allowing for lag.
* **Keep the read function short.** A snapshot install on a follower waits for reads in flight, and new reads queue
  behind it, so a long scan inside `ReadLocal` delays that follower's catch-up.
* **The cost multiplies by the replication factor**, and a core read that fails fatally does so on every replica at
  about the same time.
* There is no `IsLeader`: a role snapshot invites check-then-act. Different behavior on the leader is a worker on the
  leader next to a worker on every replica.

A worker on every replica starts once the replica has **caught up**, so its first read is never from an empty or half replayed
core. A replica that is the leader at that moment runs the usual Raft barrier. A follower waits until a leader has told
it what is committed, it has received all of that, and its core has applied it. Heartbeats do not carry the commit
index, so a restarted follower is not caught up merely because the leader is talking to it, and Raft's own "applied
index" only means the entry was handed to the state machine, so the core's own progress decides. The check runs only
while a worker waits to start and is not repeated: afterwards the worker treats the local view as a hint, and becoming
the leader later needs no new barrier. A replica that cannot reach a leader never starts the worker.

## What a worker may and may not do

A worker is **outside** the replicated state machine. It is not replayed, holds no authoritative state, and may use
`time.Now()`, randomness and external calls. Anything that must survive a restart or a change of leader goes into the
core's state. The core itself keeps its rules: no goroutines, no timers, no clock, no I/O.

Because a worker proposes updates like a client does, **every update it proposes must be idempotent, or conditional
on state it re-validates inside the update**. Two instances of a worker for one shard can briefly overlap: a
partitioned leader keeps its worker until it notices (about the leader lease, half a second by default) while a new
leader starts its own, and an update whose outcome was unknown (timeout, cancelled context) may be proposed again by
the next instance. In practice:

* A garbage-collection update takes a bounded page and re-checks expiry against `req.Now`, so repeating it is a no-op.
* A state advance carries the value the worker read and the core rejects it if the state has moved
  (compare-and-set).
* An enqueue carries a deduplication key.
* A call to anything outside the shard needs an idempotency key derived from durable state. When exactly-once matters
  the order is: record the intent through an update, make the call, record the result through an update.

Reads are hints. They come from the local replica, so a read followed by an update is not atomic: carry the
conditions the decision relied on into the update.

A worker's update that makes the core return a Go error is as fatal as a client's would be, on every replica. Treat
what a worker proposes as untrusted input in the core, exactly like client input. The generated `Updater` validates
every request first.

## Lifecycle

Each worker has a supervisor per replica that continuously converges to one rule. A leader worker runs while the node
is ready, the replica is the Raft leader, the shard is `ACTIVE`, and the node does not disable the worker. A replica
worker runs while the node is ready, the shard is `ACTIVE`, the node does not disable the worker, and the replica's
Raft is running, whether it leads or not. The rest of this section is about leader workers unless it says otherwise.

**Start.** When a replica becomes leader, the supervisor first appends a Raft barrier and waits until everything
committed before this leadership has been applied, so the worker's first local read is never older than the log. It
then records the Raft term and starts the worker. The wait is bounded by `WorkerBarrierTimeout`. A replica worker
starts as described under [Where a worker runs](#where-a-worker-runs) and is not tied to a term.

**Stop.** The worker's context is cancelled, with `context.Cause(ctx)` being a `monstera.StopCause`, when:

| Cause | Meaning |
|---|---|
| `leadership_lost` | The replica is no longer the leader. Leader workers only. |
| `term_changed` | The replica is leader again, but in a later term than the worker started in: leadership was lost and regained, and a new start needs a fresh barrier. Leader workers only. |
| `shard_inactive` | The shard is not `ACTIVE` (splitting, activating, inactive) or is frozen by a split cutoff. |
| `node_stopping` | The node is shutting down. |
| `replica_removed` | The replica is being removed from the node. |
| `replica_failed` | A core read failed fatally and the replica shut itself down (for a replica worker: the replica's Raft stopped). |
| `stalled` | The worker reported progress and then stopped reporting it (see below). |

Every proposal passes a **gate** that re-checks the instance, the replica, the shard's phase and the leadership, with
the term the worker started in, for each update. Stopping, removing a replica or a change of phase therefore takes effect on the very next proposal even while a worker is still running, and a worker that
ignores cancellation cannot write to its shard any more once it was stopped. The check and the hand-off to Raft are
one step, but handing off can wait up to `WorkerEnqueueTimeout` for the Raft leader loop, so a proposal that passed
the gate can still land just after a leadership change. That is the overlap the idempotency rules above are for. `Propose` returns
`monstera.ErrWorkerHalted` or `monstera.ErrNotLeader` in these cases; `RunEvery` treats them as the end of a tick, not
as a failure.

**Failure.** A panic, a returned error, or a return before cancellation is logged, counted, and the worker is
restarted through the same start with exponential backoff (1 s up to 30 s). A worker bug never crashes the node and
never moves leadership. (A failure of the *update* a worker proposed is different: see the previous section.)

**Stuck workers.** A hung worker cannot stall the node: it is its own goroutine, holds no node or replica lock between
calls, and cannot block applies, elections, snapshots or client traffic.

* Cancellation only reaches code that listens, and leadership can last hours, so per-call timeouts are the worker's
  job. `RunEvery` enforces one per tick (`tickTimeout`).
* A worker that does not return within `WorkerStopTimeout` after being cancelled is abandoned: logged, counted and
  replaced when it is wanted again, as long as fewer than `MaxLeakedWorkers` abandoned instances of that worker are
  still alive on the replica. A goroutine cannot be killed, so a worker that ignores its context leaks until it
  returns on its own.
* At the limit the worker cannot run on that replica, and because only the leader runs a leader worker, it would run
  nowhere for as long as the replica kept leading. So the replica reports the worker as **blocked** (in its replica
  state, with the number of leaked instances), logs an error, and asks Raft to hand leadership to another replica,
  whose worker has no abandoned instances. A replica worker that is blocked is only missing from that replica: it is
  reported as blocked and nothing else happens, because moving leadership would not bring it back. The hand-off is retried at most once per ten stop timeouts, and is counted in
  `monstera_worker_leadership_handoffs_total{result}`. It does not cure a dependency that is down for everyone: the
  worker will hang on the next leader too, but each replica needs a whole series of stuck instances to reach the limit,
  so leadership does not bounce between replicas.
* Stall detection: a worker that has reported progress (`RunEvery` does so at the start and the end of every tick; a
  custom worker calls `Progress` on its host) and then goes `WorkerStallTimeout` without reporting it is stopped with
  cause `stalled` and restarted. A worker that never reports progress is not stall-checked. `RunEvery` is idle while it
  waits for its next tick, so only a tick can stall, however long the interval: keep `WorkerStallTimeout` above your
  longest tick timeout.
* A tick that fails every time is not a stall and not a restart: it is surfaced through the metrics and the replica
  state below.

**Shutdown and removal.** Phase changes and replica removal are lock-free flags that never wait for worker
code, so a config update or a replica removal on a node never waits for a worker. Closing a removed replica's core
waits for reads still running on it (a worker's `ReadLocal` function, or a client read) for at most
`WorkerStopTimeout`, but in the background: the config apply returns and the node's other shards carry on. The node
stops its workers before closing its transport and replicas, with one shared deadline for all of them.

## Shard splits

A worker runs only while its shard is `ACTIVE`. When a split is declared, the parent turns `SPLITTING` and its worker
stops in the same instant the config is applied: from then on its proposals are rejected, so none is ever stamped for
the split. There is no worker for the split range until the children turn `ACTIVE` at the flip, when each child's
worker starts on its leader. A worker on every replica follows the same phases: it stops on every replica of the parent when the
split is declared, and starts on every replica of each child once the child is `ACTIVE` and caught up. (It proposes
nothing, so it would be safe for it to run until the cutoff; it stops with the leader workers so that one rule describes
both.) For a worker that is about to enqueue work ahead of time (a cron worker enqueueing a
minute ahead, say) the gap is harmless if it is shorter than the lookahead, and costs at most the difference
otherwise; how long seeding takes depends on the size of the shard.

## Operations

**Disabling a worker on a node** is `NodeConfig.DisabledShardWorkers`: a list of `"<core>/<worker>"` (the core is the
core implementation name from the cluster config), `"<core>/*"` for every worker of a core, or `"*"` for all. It is
read when the node starts, so changing it means restarting that node; a disabled worker never runs there and is
reported as `disabled`. There is no cluster-wide switch to stop a worker at run time. For a replica worker this is a
per-node canary: the other replicas keep running it. For a leader worker a disabled node simply has no worker while it
leads.

**Rolling out next to an external worker.** Register the in-process worker disabled, enable it per worker and per
environment, and retire the external one only afterwards. During the overlap both run at once, which the idempotency
rules above must already allow.

### Node configuration

| `NodeConfig` field | Default | |
|---|---|---|
| `WorkerPollInterval` | 500 ms | How often a supervisor re-checks whether its worker should run when nothing woke it earlier. |
| `WorkerBarrierTimeout` | 10 s | Bound on the warm-up barrier. |
| `WorkerEnqueueTimeout` | 1 s | How long a proposal may wait for the Raft leader loop to accept it. It also bounds how long stopping a worker can be held up. |
| `WorkerStopTimeout` | 10 s | How long a stopping worker may take to return before it is abandoned. |
| `WorkerStallTimeout` | 5 min | Stall detection; a negative value turns it off. |
| `WorkerMaxInflightProposals` | 64 | Unresolved proposals per worker instance. |
| `MaxLeakedWorkers` | 3 | Abandoned instances of one worker per replica. |
| `WorkerRestartBackoffMin`, `WorkerRestartBackoffMax` | 1 s, 30 s | Restart backoff after a failure. |
| `DisabledShardWorkers` | none | Workers this node never runs. |
| `WorkerLogger` | `slog.Default()` | Where worker and supervisor diagnostics go. |

### Observability

All metrics carry the labels `node`, `application`, `shard`, `replica`, `worker` and `placement` (`leader` or
`replica`), and are registered by `monstera.RegisterMetrics`. The number of instances to expect per shard follows from
the placement: `sum by (shard, worker) (monstera_worker_running)` is 1 for `leader` and the replication factor for
`replica`.

| Metric | Meaning |
|---|---|
| `monstera_worker_running` | 1 while the worker's `Run` is executing. |
| `monstera_worker_exits_total{reason}` | Why instances ended: a stop cause above, or `error`, `panic`, `returned`. |
| `monstera_worker_ticks_total{result}` | `RunEvery` ticks: `ok`, `error`, `timeout`. |
| `monstera_worker_last_success_timestamp_seconds` | Last tick that succeeded. Alert on `time()` minus it to catch a worker that fails every tick. |
| `monstera_worker_last_progress_timestamp_seconds` | Last progress report. Alert on `time()` minus it to catch a hang. |
| `monstera_worker_leaked_instances` | Abandoned instances still alive. |
| `monstera_worker_start_duration_seconds` | Time from a worker being wanted to its `Run` being called: the barrier of a leader worker, the wait for catch-up of a replica worker on a follower. |
| `monstera_worker_proposals_total{result}` | Leader worker proposals: `ok`, `error`, `halted`, `not_leader`, `enqueue_timeout`, `frozen`. |
| `monstera_worker_stop_timeouts_total` | Workers that did not stop within `WorkerStopTimeout`. |
| `monstera_worker_leadership_handoffs_total{result}` | Leadership hand-offs because a leader worker was blocked by abandoned instances: `ok`, `error`. |

`ListReplicaStates` also reports each replica's workers (name, placement, running, disabled, blocked, since when,
restarts, consecutive failed ticks, last error, leaked instances), so an operator or a test can see where a worker runs
without scraping metrics. A worker that is `blocked` is wanted on that replica but held back by abandoned instances;
alert on it. A replica worker that is not running, not disabled and not blocked on a replica is waiting for the replica
to catch up.

## Single node mode and testing

The generated nonclustered stub runs the same workers in one process (see
[Single Node Mode](/docs/single-node-mode.md)). Every shard is always led and `ACTIVE` there and has one replica, so a
worker of either placement runs from the stub's `Start()` until its `Stop()`, and its updates are serialized with every other write to the shard, so
`moab single-node` style deployments need no external worker.

A worker is a function over a typed env, so it can be tested without Raft: build the core, run the worker's tick
against the nonclustered stub (or a small hand-written `monstera.WorkerHost`), and assert on the core's state through
its public API, as for the core itself. Test the idempotency rules deliberately: run a tick twice, and run it
concurrently with a second copy.
