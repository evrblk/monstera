package monstera

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/raft"
	"github.com/evrblk/monstera/internal/shardworker"
	"github.com/evrblk/monstera/transport"
)

var (
	errNodeNotReady = errors.New("node is not in READY state")
	// errNodeNotProvisioned is returned by control-plane calls when the node has
	// no identity/config yet (UNPROVISIONED) — distinct from the generic
	// errNodeNotReady, which any non-READY state returns. The control executor
	// keys on this to decide a node needs Bootstrap rather than an update; keep the
	// two messages distinguishable.
	errNodeNotProvisioned = errors.New("node is not provisioned")
	// errLeaderUnknown is returned when the leader for a shard cannot be resolved
	// (no leader elected yet, or the forwarding hop budget was exhausted). The
	// Monstera client treats it as retryable by matching on this message string,
	// so keep the two in sync.
	errLeaderUnknown = errors.New("leader is unknown")
	// errShardFrozen is returned when a request reaches a shard frozen by a
	// split cutoff. Node-side re-routing matches on this message string when
	// the error comes back over the transport from a forwarded request, so
	// keep the two in sync.
	errShardFrozen = shardworker.ErrShardFrozen
)

// Node is a single Monstera server process. It hosts the shard replicas assigned
// to it by the cluster config, exposes Read/Update entry points that route to the
// replica owning a shard (forwarding to the Raft leader when necessary), and
// carries Raft traffic between replicas of the same shard. A Node moves through
// the INITIAL -> READY -> STOPPED lifecycle (see NodeState).
type Node struct {
	baseDir         string
	nodeId          string
	coreDescriptors ApplicationCoreDescriptors

	// mu protects replicas, clusterConfig and router together. They are a matched
	// set: every replica in the map corresponds to a replica assigned to this node
	// in clusterConfig (a replica may be inactive or still initializing, but it
	// exists in the map), and router is the index built from clusterConfig. They
	// change only on config reload. Readers hold RLock just long enough to
	// snapshot the pointers they need, never for the duration of a read/update, so
	// concurrent reads and updates are not serialized.
	mu            sync.RWMutex
	replicas      map[string]*replica
	dormant       map[string]*dormantReplica
	clusterConfig *cluster.Config
	// router is the routing index built from clusterConfig; the two are always
	// swapped together via setClusterConfigLocked.
	router *Router

	smu       sync.Mutex
	nodeState NodeState

	trans transport.DataPlane

	// raftStores hands out the stores that hold the Raft log entries and stable
	// state of the replicas, laid out as NodeConfig.RaftStore says.
	raftStores *raft.Stores

	nodeConfig NodeConfig

	// reconcilerCancel stops the background Raft-membership reconcile loop;
	// reconcilerDone is closed when that loop has exited.
	reconcilerCancel context.CancelFunc
	reconcilerDone   chan struct{}

	// metricsSamplerCancel stops the background per-replica metrics sampler;
	// metricsSamplerDone is closed when that loop has exited.
	metricsSamplerCancel context.CancelFunc
	metricsSamplerDone   chan struct{}

	// splittersMu guards splitters: the running shard-split seeding pipelines,
	// keyed by parent replica id. Splitters are stopped before every replica
	// reconcile and (re)started from the applied config after it; they resume
	// from durable progress, so the churn is cheap.
	splittersMu sync.Mutex
	splitters   map[string]*splitter

	// persistConfig writes a cluster config durably before it is acknowledged.
	// It is a field (rather than a direct cluster.WriteConfigToFile call) so tests
	// can inject a persist failure to exercise the config-apply error paths.
	// Defaults to writing to the node's config path (see NewNode).
	persistConfig func(config *cluster.Config) error

	// coreLogDest is the resolved core-log destination (NodeConfig's, or a
	// discardHandler if none was configured) — every replica's
	// appCoreAdapter writes its fatal-path lines here synchronously.
	// coreLogQueue is the shared, per-node, non-blocking queue backing the
	// success path for every replica this node hosts; closed in Stop.
	coreLogDest  slog.Handler
	coreLogQueue *coreLogQueue

	// workersReady is true while the node serves; shard workers run only then. It
	// is an atomic, not derived from nodeState, because supervisors read it while
	// Stop (which holds smu) waits for them.
	workersReady atomic.Bool
	// workerRt is the environment handed to every replica's worker supervisors.
	workerRt *shardworker.Runtime

	// closing counts the cores that are being closed in the background after their
	// replica was removed or the node stopped.
	closing sync.WaitGroup

	logger *log.Logger
}

// NodeState is the lifecycle state of a Node.
type NodeState int

const (
	// NodeStateInitial is the state before Start finishes; the node does not serve yet.
	NodeStateInitial NodeState = iota
	// NodeStateUnprovisioned means the node started without a cluster config: it
	// serves only Bootstrap (and read-only status calls), awaiting provisioning.
	NodeStateUnprovisioned
	// NodeStateReady means replicas are loaded and the node serves reads and updates.
	NodeStateReady
	// NodeStateStopped means the node has been shut down and rejects further requests.
	NodeStateStopped
)

// String returns the lowercase name of the state.
func (s NodeState) String() string {
	switch s {
	case NodeStateInitial:
		return "initial"
	case NodeStateUnprovisioned:
		return "unprovisioned"
	case NodeStateReady:
		return "ready"
	case NodeStateStopped:
		return "stopped"
	default:
		return fmt.Sprintf("NodeState(%d)", int(s))
	}
}

const (
	defaultMaxHops                     = 5
	defaultMaxReadTimeout              = 10 * time.Second
	defaultMaxUpdateTimeout            = 30 * time.Second
	defaultMembershipReconcileInterval = 1 * time.Second
	defaultMetricsSampleInterval       = 5 * time.Second
	defaultSnapshotSessionTimeout      = 30 * time.Second

	defaultWorkerPollInterval         = 500 * time.Millisecond
	defaultWorkerStopTimeout          = 10 * time.Second
	defaultWorkerStallTimeout         = 5 * time.Minute
	defaultWorkerBarrierTimeout       = 10 * time.Second
	defaultWorkerEnqueueTimeout       = 1 * time.Second
	defaultWorkerMaxInflightProposals = 64
	defaultMaxLeakedWorkers           = 3
	defaultWorkerRestartBackoffMin    = 1 * time.Second
	defaultWorkerRestartBackoffMax    = 30 * time.Second
)

// RaftStoreType selects where and how a node keeps the Raft log and stable state
// of its replicas (NodeConfig.RaftStore). The types are not interchangeable on
// disk: a node refuses to start when its raft/ directory holds another one, since
// its replicas would come up with empty logs.
type RaftStoreType = raft.StoreType

const (
	// RaftStoreBadgerPerNode keeps the Raft state of all replicas of the node in a
	// single Badger store in raft/, isolated by key prefix. It is the default.
	//
	// It uses the least memory and file handles. But Badger syncs the write-ahead
	// log once per write request, one after another on a single goroutine, so the
	// appends of all replicas on a node queue behind each other: a node's rate of
	// Raft log appends is bounded by about one over the disk's sync latency, however
	// many replicas it hosts.
	RaftStoreBadgerPerNode = raft.StoreBadgerPerNode

	// RaftStoreBadgerPerReplica gives every replica its own Badger store in
	// raft/<replicaId>. Replicas no longer queue their syncs behind each other,
	// share compaction or value log GC, and removing a replica is a directory
	// delete, at the cost of a full Badger instance (memtables, block cache,
	// background goroutines, on the order of 90 MiB of heap) per replica. That is
	// only practical for a handful of replicas per node.
	RaftStoreBadgerPerReplica = raft.StoreBadgerPerReplica

	// RaftStoreRaftWal gives every replica its own hashicorp/raft-wal write-ahead
	// log in raft/<replicaId>: segment files for the log, and a small BoltDB file
	// for the stable store and segment bookkeeping. Every replica syncs
	// independently, a log append costs about a fifth of the CPU of a Badger write,
	// and an idle replica costs nothing. Each replica preallocates one 4 MiB
	// segment on disk. The most recent log entries of a replica are also cached in
	// memory. The README of raft-wal v0.5.0, the version Monstera uses, calls the
	// library experimental; and see docs/raft-tuning.md for what it does not survive.
	RaftStoreRaftWal = raft.StoreRaftWal

	// RaftStoreInMemory is RaftStoreBadgerPerNode in memory: a single Badger store
	// shared by all replicas of the node, in RAM, with nothing in raft/. Everything
	// is lost when the node stops, so a restarted node comes back with empty Raft
	// logs and cannot rejoin its shards. For tests and debugging only.
	RaftStoreInMemory = raft.StoreInMemory
)

// NodeConfig holds tunable parameters for Node behavior.
type NodeConfig struct {
	// MaxHops bounds how many times a read/update may be forwarded between nodes
	// while chasing the current leader before giving up with errLeaderUnknown.
	MaxHops int32

	// MaxReadTimeout bounds the total time a Node.Read may take, including leader
	// discovery and forwarding to the leader.
	MaxReadTimeout time.Duration

	// MaxUpdateTimeout bounds the total time a Node.Update may take. It is also
	// the timeout passed to Raft when applying a committed log entry.
	MaxUpdateTimeout time.Duration

	// RaftStore selects where and how the node keeps the Raft log and stable state
	// of its replicas: RaftStoreBadgerPerNode (the zero value and the default),
	// RaftStoreBadgerPerReplica, RaftStoreRaftWal, or RaftStoreInMemory (not
	// durable, for tests and debugging). See their documentation for the
	// trade-offs.
	//
	// The types are not interchangeable: a node refuses to start when raft/ holds
	// the state of another one, since its replicas would come up with empty logs.
	RaftStore RaftStoreType

	// RaftElectionTimeout is how long a Raft follower waits without hearing from a
	// leader before it starts an election (hashicorp/raft randomizes it up to
	// twice). It must not be smaller than RaftHeartbeatTimeout. Together they
	// bound how long a failover takes. Zero means the default, 2s.
	RaftElectionTimeout time.Duration

	// RaftHeartbeatTimeout is how long a Raft follower waits without contact from
	// its leader before it considers the leader lost; the leader sends a heartbeat
	// to each follower ten times as often. A leader that cannot reach a quorum
	// steps down after about min(RaftHeartbeatTimeout, 500ms). Zero means the default,
	// 2s.
	RaftHeartbeatTimeout time.Duration

	// RaftCommitTimeout is the interval at which a Raft leader with nothing to
	// replicate still sends each follower an AppendEntries, only so that followers
	// learn the leader's commit index (hashicorp/raft randomizes it up to twice).
	// Every shard's leader does this to every follower, so it dominates the message
	// rate of an idle cluster, and with it the CPU of an idle cluster: hashicorp/raft's
	// own default of 50ms costs about twice the idle CPU of the 250ms default here.
	//
	// The price is staleness: after writes stop, a follower learns of the last ones
	// up to twice RaftCommitTimeout late, so that is how stale a read allowed from
	// followers (see Client.Read) can be: half a second by default. New writes are
	// not delayed by it: replication is triggered immediately, not by this timer,
	// and a read served by the leader is unaffected. Lower it if followers must
	// serve fresher reads, at the cost of idle CPU. Zero means the default, 250ms.
	RaftCommitTimeout time.Duration

	// RaftLeaderLeaseTimeout is how long a Raft leader may go without contact from
	// a quorum of its group before it steps down (it checks about once per lease).
	// Until it does, a leader cut off from its quorum goes on serving reads as the
	// leader, which a follower that cannot reach it will not, and accepting updates
	// that cannot commit; a shorter lease ends that sooner. A longer one makes a
	// leader less likely to step down over a pause that does not cost it its quorum
	// (a long GC, a stalled disk), which costs a leadership change each time.
	//
	// It must not exceed RaftHeartbeatTimeout, so that the old leader gives up
	// before its followers elect a new one, and not be below 5ms. Zero means 500ms,
	// or RaftHeartbeatTimeout if that is shorter.
	RaftLeaderLeaseTimeout time.Duration

	// MembershipReconcileInterval is how often a node re-checks, for each shard it
	// leads, that the Raft group membership matches the cluster config (adding or
	// removing voters as needed). The reconcile is idempotent and cheap when there
	// is nothing to do.
	MembershipReconcileInterval time.Duration

	// MetricsSampleInterval is how often the node samples per-replica gauge metrics
	// that reflect live Raft state (e.g. monstera_raft_replica_commit_lag).
	MetricsSampleInterval time.Duration

	// SnapshotSessionTimeout is the per-replica inactivity deadline for receiving
	// an InstallSnapshot: if no new chunk arrives within this window the follower
	// abandons the transfer and frees the main Raft goroutine blocked on it (see
	// the InstallSnapshot session handling in internal/raft). It is reset on every
	// chunk, so it never aborts a snapshot that is actively streaming.
	SnapshotSessionTimeout time.Duration

	// CoreLogDestination is where the core diagnostic log writes (see
	// docs/core-implementation.md, "Logging from a core") — a plain
	// slog.Handler, so any destination (JSON to a file, text to stdout
	// tagged with a static label) works, kept independent of every other
	// log stream in the process. nil (the default) disables it: nothing is
	// written anywhere, but a core's log.Warn(...) calls remain safe no-ops
	// either way.
	CoreLogDestination slog.Handler

	// CoreLogPolicy controls what the core diagnostic log's success path
	// keeps (see CoreLogPolicy's doc comment); it has no effect on a core's
	// fatal-path lines, which always write unfiltered. The zero value is
	// replaced with DefaultCoreLogPolicy.
	CoreLogPolicy CoreLogPolicy

	// WorkerPollInterval is how often each shard worker's supervisor re-checks
	// whether its worker should run when nothing woke it earlier. A missed
	// signal costs at most one interval.
	WorkerPollInterval time.Duration

	// WorkerStopTimeout is how long a stopping shard worker may take to return
	// before it is abandoned. An abandoned worker can no longer write to its
	// shard (its gate is closed) but its goroutine lives on.
	WorkerStopTimeout time.Duration

	// WorkerStallTimeout is how long a shard worker that reports progress may go
	// without reporting it before it is stopped and restarted. Zero means the
	// default; a negative value disables stall detection.
	WorkerStallTimeout time.Duration

	// WorkerBarrierTimeout bounds the warm-up barrier a worker waits for before
	// it starts on a newly elected leader.
	WorkerBarrierTimeout time.Duration

	// WorkerEnqueueTimeout bounds how long a shard worker's proposal may wait for
	// the Raft leader loop to accept it. It is also the longest a stopping worker
	// can hold up closing its gate.
	WorkerEnqueueTimeout time.Duration

	// WorkerMaxInflightProposals bounds the proposals of one worker instance that
	// have not resolved yet.
	WorkerMaxInflightProposals int

	// MaxLeakedWorkers bounds the abandoned instances of one worker on one
	// replica that may still be alive; at the bound that worker is not started
	// again.
	MaxLeakedWorkers int

	// WorkerRestartBackoffMin and WorkerRestartBackoffMax bound the exponential
	// delay before a worker that failed is restarted.
	WorkerRestartBackoffMin time.Duration
	WorkerRestartBackoffMax time.Duration

	// DisabledShardWorkers lists shard workers this node must not run, as
	// "core/worker" (core is the application's core implementation name), "core/*"
	// for every worker of a core, or "*" for all workers. It is a node-local
	// switch read when the node starts: use it to roll a worker out one
	// environment or node at a time.
	DisabledShardWorkers []string

	// WorkerLogger receives the diagnostics of shard workers and their
	// supervisors. nil means slog.Default().
	WorkerLogger *slog.Logger
}

var DefaultMonsteraNodeConfig = NodeConfig{
	MaxHops:          defaultMaxHops,
	MaxReadTimeout:   defaultMaxReadTimeout,
	MaxUpdateTimeout: defaultMaxUpdateTimeout,

	RaftStore: RaftStoreBadgerPerNode,

	RaftElectionTimeout:  raft.DefaultElectionTimeout,
	RaftHeartbeatTimeout: raft.DefaultHeartbeatTimeout,
	RaftCommitTimeout:    raft.DefaultCommitTimeout,
	// RaftLeaderLeaseTimeout is left zero: its default (500ms) depends on
	// RaftHeartbeatTimeout, which it may not exceed, so a copy of this config with
	// a shorter heartbeat timeout stays valid.

	MembershipReconcileInterval: defaultMembershipReconcileInterval,
	MetricsSampleInterval:       defaultMetricsSampleInterval,
	SnapshotSessionTimeout:      defaultSnapshotSessionTimeout,

	CoreLogPolicy: DefaultCoreLogPolicy,

	WorkerPollInterval:         defaultWorkerPollInterval,
	WorkerStopTimeout:          defaultWorkerStopTimeout,
	WorkerStallTimeout:         defaultWorkerStallTimeout,
	WorkerBarrierTimeout:       defaultWorkerBarrierTimeout,
	WorkerEnqueueTimeout:       defaultWorkerEnqueueTimeout,
	WorkerMaxInflightProposals: defaultWorkerMaxInflightProposals,
	MaxLeakedWorkers:           defaultMaxLeakedWorkers,
	WorkerRestartBackoffMin:    defaultWorkerRestartBackoffMin,
	WorkerRestartBackoffMax:    defaultWorkerRestartBackoffMax,
}

// withDefaults returns the config with every non-positive field replaced by its
// default.
func (c NodeConfig) withDefaults() NodeConfig {
	if c.MaxHops <= 0 {
		c.MaxHops = defaultMaxHops
	}
	if c.MaxReadTimeout <= 0 {
		c.MaxReadTimeout = defaultMaxReadTimeout
	}
	if c.MaxUpdateTimeout <= 0 {
		c.MaxUpdateTimeout = defaultMaxUpdateTimeout
	}
	if c.MembershipReconcileInterval <= 0 {
		c.MembershipReconcileInterval = defaultMembershipReconcileInterval
	}
	if c.MetricsSampleInterval <= 0 {
		c.MetricsSampleInterval = defaultMetricsSampleInterval
	}
	if c.SnapshotSessionTimeout <= 0 {
		c.SnapshotSessionTimeout = defaultSnapshotSessionTimeout
	}
	if c.CoreLogPolicy == (CoreLogPolicy{}) {
		c.CoreLogPolicy = DefaultCoreLogPolicy
	}
	if c.RaftElectionTimeout <= 0 {
		c.RaftElectionTimeout = raft.DefaultElectionTimeout
	}
	if c.RaftHeartbeatTimeout <= 0 {
		c.RaftHeartbeatTimeout = raft.DefaultHeartbeatTimeout
	}
	if c.RaftCommitTimeout <= 0 {
		c.RaftCommitTimeout = raft.DefaultCommitTimeout
	}
	if c.RaftLeaderLeaseTimeout <= 0 {
		c.RaftLeaderLeaseTimeout = min(raft.DefaultLeaderLeaseTimeout, c.RaftHeartbeatTimeout)
	}
	if c.WorkerPollInterval <= 0 {
		c.WorkerPollInterval = defaultWorkerPollInterval
	}
	if c.WorkerStopTimeout <= 0 {
		c.WorkerStopTimeout = defaultWorkerStopTimeout
	}
	if c.WorkerStallTimeout == 0 {
		c.WorkerStallTimeout = defaultWorkerStallTimeout
	}
	if c.WorkerBarrierTimeout <= 0 {
		c.WorkerBarrierTimeout = defaultWorkerBarrierTimeout
	}
	if c.WorkerEnqueueTimeout <= 0 {
		c.WorkerEnqueueTimeout = defaultWorkerEnqueueTimeout
	}
	if c.WorkerMaxInflightProposals <= 0 {
		c.WorkerMaxInflightProposals = defaultWorkerMaxInflightProposals
	}
	if c.MaxLeakedWorkers <= 0 {
		c.MaxLeakedWorkers = defaultMaxLeakedWorkers
	}
	if c.WorkerRestartBackoffMin <= 0 {
		c.WorkerRestartBackoffMin = defaultWorkerRestartBackoffMin
	}
	if c.WorkerRestartBackoffMax <= 0 {
		c.WorkerRestartBackoffMax = defaultWorkerRestartBackoffMax
	}
	if c.WorkerRestartBackoffMax < c.WorkerRestartBackoffMin {
		c.WorkerRestartBackoffMax = c.WorkerRestartBackoffMin
	}
	return c
}

// raftTimeouts returns the Raft timers of this config.
func (c NodeConfig) raftTimeouts() raft.Timeouts {
	return raft.Timeouts{
		Election:  c.RaftElectionTimeout,
		Heartbeat: c.RaftHeartbeatTimeout,
		Commit:    c.RaftCommitTimeout,

		LeaderLease: c.RaftLeaderLeaseTimeout,
	}
}

// validate reports a config that cannot run: values the Raft library rejects, or
// a Raft store type that does not exist. It expects defaults to be applied.
func (c NodeConfig) validate() error {
	if !c.RaftStore.Valid() {
		return fmt.Errorf("RaftStore: unknown type %v", c.RaftStore)
	}
	if err := c.raftTimeouts().Validate(); err != nil {
		return err
	}
	return nil
}

// newWorkerRuntime builds the environment shared by the worker supervisors of
// every replica on this node.
func (n *Node) newWorkerRuntime() *shardworker.Runtime {
	cfg := n.nodeConfig
	return shardworker.NewRuntime(shardworker.Config{
		PollInterval:   cfg.WorkerPollInterval,
		StopTimeout:    cfg.WorkerStopTimeout,
		StallTimeout:   cfg.WorkerStallTimeout,
		BarrierTimeout: cfg.WorkerBarrierTimeout,
		EnqueueTimeout: cfg.WorkerEnqueueTimeout,
		MaxInflight:    cfg.WorkerMaxInflightProposals,
		MaxLeaked:      cfg.MaxLeakedWorkers,
		BackoffMin:     cfg.WorkerRestartBackoffMin,
		BackoffMax:     cfg.WorkerRestartBackoffMax,
	}, n.workersReady.Load, cfg.DisabledShardWorkers, cfg.WorkerLogger)
}

// closeReplicaLocked shuts a replica down while n.mu is held, and so without
// waiting for anything slow: workers are cancelled, Raft is stopped and the core
// stops accepting worker reads (all quick), and the core itself is closed in the
// background once the reads still running on it return. A read that never
// returns therefore cannot hold the node lock or delay a config apply; Stop
// waits for the background closes.
func (n *Node) closeReplicaLocked(rep *replica) {
	rep.beginClose()

	n.closing.Add(1)
	go func() {
		defer n.closing.Done()
		rep.finishClose()
	}()
}

// workerSets returns the worker supervisors of every replica on this node. It
// takes only the node's read lock and never waits for worker code.
func (n *Node) workerSets() []*shardworker.Set {
	n.mu.RLock()
	defer n.mu.RUnlock()

	sets := make([]*shardworker.Set, 0, len(n.replicas))
	for _, r := range n.replicas {
		if r.workers != nil {
			sets = append(sets, r.workers)
		}
	}
	return sets
}

// pokeWorkers wakes every worker supervisor on this node to re-evaluate now
// instead of at the next poll.
func (n *Node) pokeWorkers() {
	shardworker.PokeAll(n.workerSets())
}

// stopWorkers cancels the workers of every replica with cause node_stopping and
// waits for them against one shared deadline.
func (n *Node) stopWorkers() {
	if !shardworker.StopAll(n.workerRt, n.workerSets(), shardworker.StopNodeStopping) {
		n.logger.Printf("Timed out waiting for shard workers to stop; continuing shutdown")
	}
}

// Stop shuts the node down: it stops serving, closes the transport and every
// hosted replica, and closes the Raft stores. It is safe to call more than
// once.
func (n *Node) Stop() {
	n.smu.Lock()
	defer n.smu.Unlock()

	if n.nodeState == NodeStateStopped {
		n.logger.Printf("Monstera Node already stopped")
		return
	}

	n.logger.Printf("Stopping Monstera Node")

	n.nodeState = NodeStateStopped
	n.workersReady.Store(false)
	n.setReadyMetric(false)

	// Stop the background loops before tearing down replicas so neither ever
	// touches a replica that is being closed.
	if n.reconcilerCancel != nil {
		n.reconcilerCancel()
		<-n.reconcilerDone
	}
	if n.metricsSamplerCancel != nil {
		n.metricsSamplerCancel()
		<-n.metricsSamplerDone
	}

	// Stop split seeding pipelines before closing the parent replicas they read.
	n.stopSplitters()

	// Stop shard workers before the transport closes (their in-flight proposals
	// need it) and before any replica closes.
	n.stopWorkers()

	n.trans.Close()

	n.mu.Lock()
	for _, b := range n.replicas {
		n.closeReplicaLocked(b)
	}
	n.mu.Unlock()

	// The cores close once the reads still running on them return; each wait is
	// bounded, and they run in parallel.
	n.closing.Wait()

	n.logger.Printf("Monstera Node stopped")

	n.raftStores.Close()
	n.coreLogQueue.close()
}

// Start loads the replicas assigned to this node from the cluster config,
// bootstraps their Raft groups where needed, and marks the node READY. It panics
// if loading or bootstrapping fails: the node cannot serve without its replicas.
func (n *Node) Start() {
	n.smu.Lock()
	defer n.smu.Unlock()

	// Populate replicas from clusterConfig under mu so the pair stays consistent
	// even if a config reload races the initial load. There is no reader
	// contention here: reads/updates bail out on the non-READY state first.
	// mu is released explicitly (not deferred) before starting the reconciler.
	n.mu.Lock()

	if n.clusterConfig == nil {
		// No config yet: come up UNPROVISIONED and serve only Bootstrap.
		n.mu.Unlock()
		n.nodeState = NodeStateUnprovisioned
		n.logger.Printf("Node is unprovisioned; awaiting Bootstrap")
		return
	}

	n.logger.Printf("Starting Monstera Node. Config version: %d", n.clusterConfig.Version)

	n.logger.Printf("Loading cores...")
	if err := n.reconcileReplicasLocked(); err != nil {
		n.mu.Unlock()
		panic(err)
	}

	if err := n.bootstrapShards(); err != nil {
		n.mu.Unlock()
		panic(err)
	}

	n.logger.Printf("Node loaded %d replicas", len(n.replicas))
	config := n.clusterConfig
	n.mu.Unlock()

	// Feed the transport the config we came up with, so it can resolve peer
	// addresses for Raft traffic and request forwarding. The transport is built
	// without a config; this is the provisioned-on-restart counterpart to the
	// pushes in Bootstrap and UpdateClusterConfig.
	n.refreshTransportConfig(config)

	n.nodeState = NodeStateReady
	n.workersReady.Store(true)
	n.pokeWorkers()
	n.setReadyMetric(true)
	n.setConfigVersionMetric(config.Version)
	n.logger.Printf("Node is ready")

	// Continuously converge Raft membership to the config for shards this node
	// leads (also picks up config changes and leadership handoffs over time).
	n.startReconciler()
	n.startMetricsSampler()

	// Start split seeding pipelines for any splitting shards in the applied
	// config (a node restart mid-split resumes from durable progress).
	n.startSplitters()
}

// setReadyMetric publishes the monstera_node_ready gauge for this node (1 when
// serving, 0 otherwise). It is a no-op until the node has an id — a
// never-bootstrapped node has none to label yet.
func (n *Node) setReadyMetric(ready bool) {
	if n.nodeId == "" {
		return
	}
	v := 0.0
	if ready {
		v = 1.0
	}
	nodeReady.WithLabelValues(n.nodeId).Set(v)
}

// setConfigVersionMetric publishes the monstera_config_version_number gauge for
// this node. Like setReadyMetric it is a no-op until the node has an id.
func (n *Node) setConfigVersionMetric(version int64) {
	if n.nodeId == "" {
		return
	}
	configVersion.WithLabelValues(n.nodeId).Set(float64(version))
}

// Bootstrap provisions an UNPROVISIONED node: it assigns the node its id, installs
// the cluster config, creates the node's replicas, and transitions to READY. The
// id is assigned here (this is the only place a node's identity is set) and must
// name a node present in the config. Subsequent config changes go through
// UpdateClusterConfig.
//
// Bootstrap is idempotent with respect to identity: calling it on a node already
// provisioned as the same nodeId is a no-op success (so it is safe for an operator
// to bootstrap manually and for a control action to retry). It does not change the
// applied config in that case — the node may already be at a newer version. A
// bootstrap for a different nodeId is rejected: identity is immutable once set.
func (n *Node) Bootstrap(ctx context.Context, nodeId string, config *cluster.Config) error {
	n.smu.Lock()
	defer n.smu.Unlock()

	if n.nodeState != NodeStateUnprovisioned {
		if nodeId != "" && nodeId != n.nodeId {
			return fmt.Errorf("node is already provisioned as %q, cannot bootstrap as %q", n.nodeId, nodeId)
		}
		n.logger.Printf("Bootstrap is a no-op: node already provisioned as %q", n.nodeId)
		return nil
	}

	if nodeId == "" {
		return fmt.Errorf("bootstrap requires a node id")
	}
	// The config must be internally valid on its own: it is persisted below and
	// re-validated by LoadConfigFromFile on every restart — accepting an invalid
	// one here would wedge the node at the next start.
	if err := config.Validate(); err != nil {
		return fmt.Errorf("invalid cluster config: %w", err)
	}
	if _, err := config.GetNode(nodeId); err != nil {
		return fmt.Errorf("node %s not found in bootstrap config", nodeId)
	}
	for _, a := range config.GetApplications() {
		if _, ok := n.coreDescriptors[a.Implementation]; !ok {
			return fmt.Errorf("no core implementation registered for %s", a.Implementation)
		}
	}

	// Persist the config, then the identity (identity is the commit marker: a
	// crash between the two leaves the node unprovisioned and re-bootstrappable).
	if err := n.persistConfig(config); err != nil {
		return fmt.Errorf("persisting cluster config: %w", err)
	}
	if err := writeNodeIdentity(n.baseDir, nodeId); err != nil {
		return fmt.Errorf("persisting node identity: %w", err)
	}

	n.mu.Lock()
	n.nodeId = nodeId
	// Rebuild the logger now that the node has an identity, so subsequent log lines
	// (reconcile, membership, serving) carry the node id prefix instead of the empty
	// "[]" a freshly-started unprovisioned node had. Safe to reassign here: the node
	// is not serving yet and nothing else reads n.logger while UNPROVISIONED.
	n.logger = log.New(os.Stderr, fmt.Sprintf("[%s] ", nodeId), log.LstdFlags)
	n.setClusterConfigLocked(config)
	if err := n.reconcileReplicasLocked(); err != nil {
		n.mu.Unlock()
		return err
	}
	if err := n.bootstrapShards(); err != nil {
		n.mu.Unlock()
		return err
	}
	n.mu.Unlock()

	// The transport was built before this node had a config; give it the config
	// now so it can reach peers.
	n.refreshTransportConfig(config)

	n.nodeState = NodeStateReady
	n.workersReady.Store(true)
	n.pokeWorkers()
	n.setReadyMetric(true)
	n.setConfigVersionMetric(config.Version)
	n.logger.Printf("Node bootstrapped at config version %d; ready", config.Version)

	n.startReconciler()
	n.startMetricsSampler()

	// Start split seeding for any splitting shards already present in the bootstrap
	// config (mirrors Start; without this, bootstrapping into a mid-split config
	// would leave seeding dormant).
	n.startSplitters()

	return nil
}

// Read serves a read for the shard that owns req. When follower reads are allowed
// it is served from the local replica directly (possibly stale); otherwise it is
// served locally only if this replica is the Raft leader, and forwarded to the
// leader's node otherwise. It returns errLeaderUnknown once the forwarding hop
// budget (MaxHops) is exhausted.
func (n *Node) Read(ctx context.Context, req *transport.ReadRequest) (*transport.ReadResponse, error) {
	if n.NodeState() != NodeStateReady {
		return nil, errNodeNotReady
	}

	ctx, cancel := context.WithTimeout(ctx, n.nodeConfig.MaxReadTimeout)
	defer cancel()

	r, router, err := n.replicaForShard(req.ApplicationName, req.ShardId, req.ShardKey, req.HasShardKey)
	if err != nil {
		return nil, err
	}

	// A shard frozen by a split cutoff serves nothing anymore: its children own
	// the range. Re-route by shard key to the local child (co-location
	// guarantees it is here). Key-less (forwarded) requests propagate the
	// typed error back to the origin node, which has the key.
	if r.frozenAt() > 0 {
		return n.rerouteRead(ctx, req, r.shardId)
	}

	// Follower reads accept stale data, so any replica (including this one) can serve.
	if req.AllowReadFromFollowers {
		resp, err := r.Read(req.Payload)
		if err != nil {
			return nil, err
		}
		return &transport.ReadResponse{
			Payload: resp.Data,
		}, nil
	}

	// Otherwise only the leader may serve, to avoid returning stale data.
	if r.IsLeader() {
		resp, err := r.Read(req.Payload)
		if err != nil {
			return nil, err
		}
		return &transport.ReadResponse{
			Payload: resp.Data,
		}, nil
	}

	// This replica is a follower: forward to the leader, unless the request has
	// already been forwarded too many times (guards against redirect loops).
	if req.Hops >= n.nodeConfig.MaxHops {
		return nil, errLeaderUnknown
	}

	leaderReplicaId, err := r.GetRaftLeader(ctx)
	if err != nil {
		return nil, errLeaderUnknown
	}

	leaderReplica, err := router.GetReplica(leaderReplicaId)
	if err != nil {
		return nil, errLeaderUnknown
	}

	// Forward to the leader's node. Pin the target by shard id (the leader hosts
	// this exact shard's replica) and drop the shard key so the receiving node
	// does not re-resolve it against a possibly different config version.
	forward := &transport.ReadRequest{
		ApplicationName:        req.ApplicationName,
		ShardId:                r.shardId,
		Payload:                req.Payload,
		AllowReadFromFollowers: req.AllowReadFromFollowers,
		Hops:                   req.Hops + 1,
	}

	resp, err := n.trans.Read(ctx, leaderReplica.NodeId, forward)
	// The leader may have frozen the shard (split cutoff) before our forward
	// arrived; we still hold the shard key, so re-route to the child here.
	if err != nil && isShardFrozenError(err) {
		return n.rerouteRead(ctx, req, r.shardId)
	}
	// If the leader we forwarded to was unreachable it likely just failed; wait
	// for a new election (excluding the old leader) and retry once against it.
	if err != nil && isUnavailableError(err) {
		newLeaderReplicaId, waitErr := r.WaitForNewLeader(ctx, leaderReplicaId)
		if waitErr != nil {
			return nil, errLeaderUnknown
		}
		newLeaderReplica, clusterErr := router.GetReplica(newLeaderReplicaId)
		if clusterErr != nil {
			return nil, errLeaderUnknown
		}
		return n.trans.Read(ctx, newLeaderReplica.NodeId, forward)
	}
	return resp, err
}

// Update applies a write to the shard that owns req. Writes must go through the
// Raft leader: if this replica is the leader the write is applied (and replicated)
// locally, otherwise the request is forwarded to the leader's node. It returns
// errLeaderUnknown once the forwarding hop budget (MaxHops) is exhausted.
func (n *Node) Update(ctx context.Context, req *transport.UpdateRequest) (*transport.UpdateResponse, error) {
	if n.NodeState() != NodeStateReady {
		return nil, errNodeNotReady
	}

	ctx, cancel := context.WithTimeout(ctx, n.nodeConfig.MaxUpdateTimeout)
	defer cancel()

	r, router, err := n.replicaForShard(req.ApplicationName, req.ShardId, req.ShardKey, req.HasShardKey)
	if err != nil {
		return nil, err
	}

	// A shard frozen by a split cutoff accepts no writes anymore: its children
	// own the range (see Read for the routing rules).
	if r.frozenAt() > 0 {
		return n.rerouteUpdate(ctx, req, r.shardId)
	}

	// Writes are applied only on the leader.
	if r.IsLeader() {
		resp, raftLogIndex, err := r.Update(req.Payload, req.ShardKey, req.HasShardKey)
		if err != nil {
			// The cutoff may have committed between the frozen check above and
			// the propose: the write mutated nothing; re-route it.
			if errors.Is(err, errShardFrozen) {
				return n.rerouteUpdate(ctx, req, r.shardId)
			}
			return nil, err
		}
		return &transport.UpdateResponse{
			Payload:      resp.Data,
			RaftLogIndex: raftLogIndex,
		}, nil
	}

	// This replica is a follower: forward to the leader, unless the request has
	// already been forwarded too many times (guards against redirect loops).
	if req.Hops >= n.nodeConfig.MaxHops {
		return nil, errLeaderUnknown
	}

	leaderReplicaId, err := r.GetRaftLeader(ctx)
	if err != nil {
		return nil, errLeaderUnknown
	}

	leaderReplica, err := router.GetReplica(leaderReplicaId)
	if err != nil {
		return nil, errLeaderUnknown
	}

	// Forward to the leader's node, pinned by shard id (the leader hosts this
	// exact shard's replica). The shard key is kept: the receiving node still
	// re-resolves by key against its own config, which is always correct
	// because a key's owning routable shard only changes at a split cutoff —
	// and a splitting leader needs the key to stamp the replicated command.
	forward := &transport.UpdateRequest{
		ApplicationName: req.ApplicationName,
		ShardId:         r.shardId,
		ShardKey:        req.ShardKey,
		HasShardKey:     req.HasShardKey,
		Payload:         req.Payload,
		Hops:            req.Hops + 1,
	}

	resp, err := n.trans.Update(ctx, leaderReplica.NodeId, forward)
	// The leader may have frozen the shard (split cutoff) before our forward
	// arrived; we still hold the shard key, so re-route to the child here.
	if err != nil && isShardFrozenError(err) {
		return n.rerouteUpdate(ctx, req, r.shardId)
	}
	// If the leader we forwarded to was unreachable it likely just failed; wait
	// for a new election (excluding the old leader) and retry once against it.
	if err != nil && isUnavailableError(err) {
		newLeaderReplicaId, waitErr := r.WaitForNewLeader(ctx, leaderReplicaId)
		if waitErr != nil {
			return nil, errLeaderUnknown
		}
		newLeaderReplica, clusterErr := router.GetReplica(newLeaderReplicaId)
		if clusterErr != nil {
			return nil, errLeaderUnknown
		}
		return n.trans.Update(ctx, newLeaderReplica.NodeId, forward)
	}
	return resp, err
}

// rerouteRead re-dispatches a read that hit a frozen (split) parent shard to
// the child that owns its shard key. Key-less requests (forwards dropped the
// key) return errShardFrozen so the origin node — which has the key — can
// re-route instead.
func (n *Node) rerouteRead(ctx context.Context, req *transport.ReadRequest, parentShardId string) (*transport.ReadResponse, error) {
	childShardId, err := n.childShardOwningKey(parentShardId, req.ShardKey, req.HasShardKey)
	if err != nil {
		return nil, err
	}
	if err := n.awaitLocalReplica(ctx, req.ApplicationName, childShardId); err != nil {
		return nil, err
	}
	return n.Read(ctx, &transport.ReadRequest{
		ApplicationName:        req.ApplicationName,
		ShardId:                childShardId,
		Payload:                req.Payload,
		AllowReadFromFollowers: req.AllowReadFromFollowers,
		Hops:                   req.Hops + 1,
	})
}

// rerouteUpdate is the write-side counterpart of rerouteRead. The rejected
// write mutated nothing on the parent, so re-dispatching it to the child is
// the same at-least-once delivery the system already has.
func (n *Node) rerouteUpdate(ctx context.Context, req *transport.UpdateRequest, parentShardId string) (*transport.UpdateResponse, error) {
	childShardId, err := n.childShardOwningKey(parentShardId, req.ShardKey, req.HasShardKey)
	if err != nil {
		return nil, err
	}
	if err := n.awaitLocalReplica(ctx, req.ApplicationName, childShardId); err != nil {
		return nil, err
	}
	return n.Update(ctx, &transport.UpdateRequest{
		ApplicationName: req.ApplicationName,
		ShardId:         childShardId,
		Payload:         req.Payload,
		Hops:            req.Hops + 1,
	})
}

// childShardOwningKey resolves the child of a (frozen) parent shard that owns
// shardKey, from this node's own applied config. Children are identified by
// ParentId, independent of the config version's routing states, so this works
// on both sides of the split's config flip.
func (n *Node) childShardOwningKey(parentShardId string, shardKey cluster.ShardKey, hasShardKey bool) (string, error) {
	if !hasShardKey {
		return "", errShardFrozen
	}

	n.mu.RLock()
	clusterConfig := n.clusterConfig
	n.mu.RUnlock()

	var children []*cluster.Shard
	for _, a := range clusterConfig.Applications {
		for _, sh := range a.Shards {
			if sh.ParentId == parentShardId {
				children = append(children, sh)
			}
		}
	}
	child := shardOwningKey(children, shardKey)
	if child == nil {
		// The children partition the frozen parent's range; a routed key
		// always has an owner on a valid config.
		return "", fmt.Errorf("no child of frozen shard %s owns shard key %s", parentShardId, shardKey)
	}
	return child.Id, nil
}

// awaitLocalReplica waits (bounded by ctx) for a serving local replica of the
// given shard to exist. It bridges the short window between the cutoff freeze
// and the promotion of the seeded children, so requests in that window are
// delayed rather than failed.
func (n *Node) awaitLocalReplica(ctx context.Context, applicationName string, shardId string) error {
	for {
		if _, _, err := n.replicaForShard(applicationName, shardId, 0, false); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for promoted replica of shard %s: %w", shardId, ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
}

// SplitCutoff proposes the shard-split CUTOFF command through this node's
// replica of the given shard, which must be the Raft leader (callers locate
// the leader via ListReplicaStates). It freezes the shard at the returned log
// index. Idempotent: an already-frozen shard returns its original cutoff
// index.
func (n *Node) SplitCutoff(ctx context.Context, shardId string) (uint64, error) {
	if n.NodeState() != NodeStateReady {
		return 0, errNodeNotReady
	}

	n.mu.RLock()
	var r *replica
	for _, rep := range n.replicas {
		if rep.shardId == shardId {
			r = rep
			break
		}
	}
	var shardState cluster.ShardState
	var childShardIds []string
	if r != nil {
		if shard, err := n.clusterConfig.GetShard(shardId); err == nil {
			shardState = shard.State
		}
		for _, a := range n.clusterConfig.Applications {
			for _, sh := range a.Shards {
				if sh.ParentId == shardId && sh.State == cluster.ShardState_SHARD_STATE_ACTIVATING {
					childShardIds = append(childShardIds, sh.Id)
				}
			}
		}
	}
	n.mu.RUnlock()

	if r == nil {
		return 0, fmt.Errorf("no replica for shard %s on this node", shardId)
	}
	if m := r.frozenAt(); m > 0 {
		return m, nil
	}
	// Defense in depth: a cutoff for a shard the local config does not show as
	// splitting (with children) indicates an operational bug.
	if shardState != cluster.ShardState_SHARD_STATE_SPLITTING {
		return 0, fmt.Errorf("shard %s is not splitting in the applied config", shardId)
	}
	if len(childShardIds) < 2 {
		return 0, fmt.Errorf("shard %s has %d activating children in the applied config, need at least 2", shardId, len(childShardIds))
	}
	if !r.IsLeader() {
		return 0, errLeaderUnknown
	}
	return r.SplitCutoff(childShardIds)
}

// TriggerSnapshot asks the replica with the given id to take a Raft snapshot.
func (n *Node) TriggerSnapshot(replicaId string) error {
	if n.NodeState() != NodeStateReady {
		return errNodeNotReady
	}

	r, err := n.getReplica(replicaId)
	if err != nil {
		return err
	}

	r.TriggerSnapshot()

	return nil
}

// ListSnapshots returns the snapshots stored for the replica with the given id.
// It reads the replica's snapshot store from disk, so it is meant for on-demand
// admin/ops use rather than frequent polling.
func (n *Node) ListSnapshots(replicaId string) ([]*transport.RaftSnapshot, error) {
	if n.NodeState() != NodeStateReady {
		return nil, errNodeNotReady
	}

	r, err := n.getReplica(replicaId)
	if err != nil {
		return nil, err
	}

	metas, err := r.ListSnapshots()
	if err != nil {
		return nil, err
	}

	// Convert the internal/raft metadata to the exportable transport type so
	// external callers can name the return type.
	snapshots := make([]*transport.RaftSnapshot, len(metas))
	for i, m := range metas {
		snapshots[i] = &transport.RaftSnapshot{
			Id:    m.Id,
			Index: m.Index,
			Term:  m.Term,
			Size:  m.Size,
		}
	}
	return snapshots, nil
}

// LeadershipTransfer asks the replica with the given id to hand off Raft
// leadership to another replica in its group (used for graceful node drain).
func (n *Node) LeadershipTransfer(replicaId string) error {
	if n.NodeState() != NodeStateReady {
		return errNodeNotReady
	}

	r, err := n.getReplica(replicaId)
	if err != nil {
		return err
	}

	return r.LeadershipTransfer()
}

// RaftMessage delivers a raw Raft protocol message to the target replica hosted
// on this node. It is the receiving end of the Raft transport between replicas of
// the same shard.
func (n *Node) RaftMessage(ctx context.Context, req *transport.RaftMessageRequest) (*transport.RaftMessageResponse, error) {
	if n.NodeState() != NodeStateReady {
		return nil, errNodeNotReady
	}

	r, err := n.getReplica(req.ReplicaId)
	if err != nil {
		return nil, err
	}

	return r.RaftMessage(req)
}

// ListReplicas returns a snapshot of the replicas currently hosted on this node.
// ReplicaStates returns the observed state of every replica hosted on this
// node: serving replicas with their live Raft state and stats, and dormant
// (seeding) replicas of activating shards with their seeding progress. It is
// the single producer behind ListReplicaStates on both transports.
func (n *Node) ReplicaStates() []*transport.ReplicaState {
	n.mu.RLock()
	serving := make([]*replica, 0, len(n.replicas))
	for _, r := range n.replicas {
		serving = append(serving, r)
	}
	dormant := make([]*dormantReplica, 0, len(n.dormant))
	for _, d := range n.dormant {
		dormant = append(dormant, d)
	}
	// Local parent replicas' applied indexes, for PersistedShared seeding
	// progress (their children's data IS the parent's rows).
	parentApplied := make(map[string]uint64)
	for _, d := range dormant {
		if d.coreType != CoreTypePersistedShared {
			continue
		}
		for _, r := range n.replicas {
			if r.shardId == d.parentShardId {
				parentApplied[d.parentShardId] = r.GetRaftStats().AppliedIndex
			}
		}
	}
	n.mu.RUnlock()

	states := make([]*transport.ReplicaState, 0, len(serving)+len(dormant))
	for _, r := range serving {
		var raftState transport.RaftState
		switch s := r.GetRaftState(); s {
		case raft.Follower:
			raftState = transport.RaftStateFollower
		case raft.Candidate:
			raftState = transport.RaftStateCandidate
		case raft.Leader:
			raftState = transport.RaftStateLeader
		case raft.Shutdown:
			raftState = transport.RaftStateDead
		default:
			panic(fmt.Sprintf("unknown raft state: %v", s))
		}

		rs := r.GetRaftStats()
		states = append(states, &transport.ReplicaState{
			ReplicaId: r.replicaId,
			RaftState: raftState,
			Frozen:    r.frozenAt() > 0,
			Workers:   r.workers.States(),
			Stats: transport.RaftStats{
				Term:              rs.Term,
				LastLogIndex:      rs.LastLogIndex,
				LastLogTerm:       rs.LastLogTerm,
				CommitIndex:       rs.CommitIndex,
				AppliedIndex:      rs.AppliedIndex,
				FSMPending:        rs.FSMPending,
				LastSnapshotIndex: rs.LastSnapshotIndex,
				LastSnapshotTerm:  rs.LastSnapshotTerm,
				NumPeers:          rs.NumPeers,
				LastContact:       rs.LastContact,
			},
		})
	}
	for _, d := range dormant {
		states = append(states, &transport.ReplicaState{
			ReplicaId:   d.replicaId,
			RaftState:   transport.RaftStateSeeding,
			Seeding:     true,
			SeededIndex: d.seededIndex(parentApplied),
		})
	}
	return states
}

// seededIndex reports how far this dormant replica's durable seed has
// progressed, in parent log indexes. parentApplied carries local parent
// replicas' applied indexes (used for PersistedShared, whose children alias
// the parent's rows and are therefore always exactly as fresh as the parent).
func (d *dormantReplica) seededIndex(parentApplied map[string]uint64) uint64 {
	switch d.coreType {
	case CoreTypeInMemory:
		last, err := d.seeder.LastSeededIndex()
		if err != nil {
			return 0
		}
		return last
	case CoreTypePersistedExclusive:
		idx, err := d.seeder.CatchUpIndex()
		if err != nil {
			return 0
		}
		return idx
	case CoreTypePersistedShared:
		return parentApplied[d.parentShardId]
	default:
		return 0
	}
}

// NodeState returns the node's current lifecycle state.
func (n *Node) NodeState() NodeState {
	n.smu.Lock()
	defer n.smu.Unlock()

	return n.nodeState
}

// NodeId returns this node's id in the cluster config.
func (n *Node) NodeId() string {
	return n.nodeId
}

// GetClusterConfig returns an independent deep copy of the cluster config this
// node is currently running with, so callers may freely retain, serialize or
// mutate it without racing the node's wholesale config swaps. Returns nil if the
// node has no config yet (unprovisioned). Useful for inspecting the applied
// config version on each node.
func (n *Node) GetClusterConfig() *cluster.Config {
	n.mu.RLock()
	defer n.mu.RUnlock()

	if n.clusterConfig == nil {
		return nil
	}
	return proto.Clone(n.clusterConfig).(*cluster.Config)
}

// setClusterConfigLocked swaps in a new cluster config together with the routing
// index built from it, keeping the pair consistent. Must be called with n.mu
// held for writing.
func (n *Node) setClusterConfigLocked(cfg *cluster.Config) {
	n.clusterConfig = cfg
	n.router = NewRouter(cfg)
}

// UpdateClusterConfig installs a new cluster config: it persists the config,
// swaps it in, and reconciles this node's replicas and Raft group membership to
// match. This is the only place replicas and clusterConfig change after startup;
// the persist + swap + replica reconcile happen under mu so readers always
// observe a config that matches the replica map. It also refreshes the
// transport's view of the cluster so it can dial added nodes and drop
// connections to removed ones.
func (n *Node) UpdateClusterConfig(ctx context.Context, newConfig *cluster.Config) error {
	// Distinguish "never provisioned" (caller should Bootstrap) from a node that
	// is provisioned but simply not READY yet (still booting — caller should
	// wait/retry, not Bootstrap).
	switch n.NodeState() {
	case NodeStateReady:
	case NodeStateUnprovisioned:
		return errNodeNotProvisioned
	default:
		return errNodeNotReady
	}

	// The new config must be internally valid on its own.
	if err := newConfig.Validate(); err != nil {
		return fmt.Errorf("invalid cluster config: %w", err)
	}

	// The config must also be applicable to THIS node: it must still contain the
	// node, and every application must have a registered core implementation
	// (mirrors Bootstrap and NewNode). These are node-local concerns, so they are
	// checked here rather than in ValidateTransition — and they must be checked
	// before the config is persisted: reconcile failing after the write would
	// leave a config on disk that NewNode refuses to start with.
	nodeId := n.NodeId()
	if _, err := newConfig.GetNode(nodeId); err != nil {
		return fmt.Errorf("node %s not found in new cluster config", nodeId)
	}
	for _, a := range newConfig.GetApplications() {
		if _, ok := n.coreDescriptors[a.Implementation]; !ok {
			return fmt.Errorf("no core implementation registered for %s", a.Implementation)
		}
	}

	// Stop all split seeding pipelines before touching the replica maps.
	n.stopSplitters()

	// Restart seeding on EVERY exit path below: a failure after this point (config
	// persist, replica reconcile, shard bootstrap) must not leave this node's
	// in-flight splits silently halted until the next successful apply or restart.
	// startSplitters re-derives its work from the live config and resumes from
	// durable progress, so it is correct whether we bail before or after the swap.
	defer n.startSplitters()

	n.mu.Lock()

	// The transition from the currently applied config to the new one must be
	// safe (no shard removal, no replica reassignment, monotonic version, ...).
	// This is checked under mu against the live config so concurrent updates
	// can't race past each other.
	if err := cluster.ValidateTransition(n.clusterConfig, newConfig); err != nil {
		n.mu.Unlock()
		return fmt.Errorf("invalid cluster config transition: %w", err)
	}

	// Persist the new config durably before acknowledging the swap, so a restart
	// resumes at the applied version rather than a stale seed. The write is atomic
	// (temp + fsync + rename), so a crash never leaves a torn config.
	if err := n.persistConfig(newConfig); err != nil {
		n.mu.Unlock()
		return fmt.Errorf("persisting cluster config: %w", err)
	}

	// replicas, clusterConfig and router must be updated together under mu so they
	// stay a matched set.
	n.setClusterConfigLocked(newConfig)

	if err := n.reconcileReplicasLocked(); err != nil {
		n.mu.Unlock()
		return err
	}
	if err := n.bootstrapShards(); err != nil {
		n.mu.Unlock()
		return err
	}
	n.mu.Unlock()

	// The new config's phases are already stored on the replicas (a lock-free
	// store inside reconcile); wake the supervisors so they act on them now
	// instead of at the next poll.
	n.pokeWorkers()

	// Refresh the transport's view of the cluster so it can dial newly added nodes
	// (and drop connections to removed ones) before membership changes trigger
	// replication to them.
	n.refreshTransportConfig(newConfig)

	// Apply any Raft membership changes for shards this node leads (add/remove
	// voters). Runs without n.mu since it makes replicated Raft calls.
	n.reconcileRaftMembership()

	n.setConfigVersionMetric(newConfig.Version)

	return nil
}

// refreshTransportConfig tells the transport about the current cluster config, if
// the transport resolves node addresses from it (see transport.ClusterConfigConsumer).
func (n *Node) refreshTransportConfig(config *cluster.Config) {
	if c, ok := n.trans.(transport.ClusterConfigConsumer); ok {
		c.SetClusterConfig(config)
	}
}

// getReplica looks up a replica hosted on this node by its replica id. It is used
// by the Raft and admin paths (RaftMessage, TriggerSnapshot, LeadershipTransfer)
// that address a specific replica; the read/update path uses replicaForShard.
func (n *Node) getReplica(replicaId string) (*replica, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	r, ok := n.replicas[replicaId]
	if !ok {
		return nil, fmt.Errorf("no replica %s found on this node %s", replicaId, n.nodeId)
	}
	return r, nil
}

// replicaForShard resolves the local replica that owns the request together with
// the routing index used to resolve it, as a consistent snapshot taken under a
// single read lock. Because replicas and router are only ever mutated together
// (on config reload), the returned pair is guaranteed to match, and the lock is
// released before the caller performs the actual read/update so it never
// serializes them. The returned router is what the caller must use to resolve
// the shard's leader replica, so leader resolution sees the same config version
// that resolved the shard.
//
// For sharded requests (hasShardKey is true) the owning shard is resolved from
// shardKey against this node's own config, so routing is correct even when the
// caller's config is a different version (e.g. mid-split or during a rolling
// config rollout). For direct-shard requests (hasShardKey is false) the shard is
// taken from shardId as-is. A node hosts at most one replica per shard, so the
// shard determines the replica uniquely.
func (n *Node) replicaForShard(applicationName string, shardId string, shardKey cluster.ShardKey, hasShardKey bool) (*replica, *Router, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	router := n.router

	targetShardId := shardId
	if hasShardKey {
		shard, err := router.FindShardByShardKey(applicationName, shardKey)
		if err != nil {
			return nil, nil, err
		}
		targetShardId = shard.Id
	}

	for _, r := range n.replicas {
		if r.shardId == targetShardId {
			return r, router, nil
		}
	}

	return nil, nil, fmt.Errorf("no replica for shard %s (application %s) found on this node %s", targetShardId, applicationName, n.nodeId)
}

// reconcileReplicasLocked brings the replica map into agreement with the cluster
// config: it creates replicas newly assigned to this node and closes+deletes
// replicas no longer assigned here. It is idempotent (safe to run on Start and on
// every config change) and must be called with n.mu held.
//
// New replicas are NOT bootstrapped here — an added replica joins an existing
// Raft group when that group's leader adds it as a voter (see
// reconcileRaftMembership); brand-new shards are bootstrapped by bootstrapShards.
func (n *Node) reconcileReplicasLocked() error {
	clusterConfig := n.clusterConfig

	if _, err := clusterConfig.GetNode(n.nodeId); err != nil {
		return fmt.Errorf("node %s not found in cluster config", n.nodeId)
	}

	// Desired replicas assigned to this node.
	desired := make(map[string]placement)
	for _, a := range clusterConfig.Applications {
		for _, s := range a.Shards {
			for _, r := range s.Replicas {
				if r.NodeId == n.nodeId {
					desired[r.Id] = placement{app: a, shard: s, replica: r}
				}
			}
		}
	}

	// Create replicas newly assigned to this node. Replicas of ACTIVATING
	// shards are created DORMANT: no core, no Raft — just their durable stores,
	// which the split seeding pipeline fills locally. They are promoted to
	// serving replicas when their shard leaves the activating state.
	for id, p := range desired {
		coreDescriptor, ok := n.coreDescriptors[p.app.Implementation]
		if !ok {
			return fmt.Errorf("no core registered for %s", p.app.Implementation)
		}

		if p.shard.State == cluster.ShardState_SHARD_STATE_ACTIVATING {
			if _, ok := n.dormant[id]; ok {
				continue
			}
			if _, ok := n.replicas[id]; ok {
				// Already promoted by cutoff finalization; the config flip
				// (activating -> active) will catch up with reality.
				continue
			}
			raftStore, err := n.raftStores.ForReplica(id)
			if err != nil {
				return fmt.Errorf("dormant replica %s (shard %s): %w", id, p.shard.Id, err)
			}
			n.dormant[id] = &dormantReplica{
				applicationName: p.app.Name,
				shardId:         p.shard.Id,
				parentShardId:   p.shard.ParentId,
				replicaId:       id,
				coreType:        coreDescriptor.CoreType,
				seeder:          raft.NewSeeder(n.baseDir, id, raftStore),
			}
			n.logger.Printf("Created dormant replica %s (activating shard %s, parent %s)", id, p.shard.Id, p.shard.ParentId)
			continue
		}

		if _, ok := n.replicas[id]; ok {
			continue
		}
		// Promotion: a previously dormant replica whose shard is no longer
		// activating starts as a regular replica over its seeded stores. The
		// Seeder must be discarded before the live Raft is constructed.
		applicationCore := coreDescriptor.CoreFactoryFunc(p.shard, p.replica)
		// A bad worker registration fails the apply before anything is built or
		// discarded, instead of panicking later with the node lock held.
		if err := validateCoreWorkers(applicationCore); err != nil {
			applicationCore.Close()
			return fmt.Errorf("replica %s (shard %s): %w", id, p.shard.Id, err)
		}
		raftStore, err := n.raftStores.ForReplica(id)
		if err != nil {
			applicationCore.Close()
			return fmt.Errorf("replica %s (shard %s): %w", id, p.shard.Id, err)
		}
		if _, ok := n.dormant[id]; ok {
			delete(n.dormant, id)
			n.logger.Printf("Promoting seeded replica %s (shard %s)", id, p.shard.Id)
		}
		rep, err := newReplica(n.baseDir, p.app.Name, p.shard.Id, id, n.nodeId, applicationCore, n.trans, raftStore, coreDescriptor.CoreType.RestoreSnapshotOnStart(), n.nodeConfig.MaxUpdateTimeout, n.nodeConfig.SnapshotSessionTimeout, n.nodeConfig.raftTimeouts(), n.nodeConfig.CoreLogPolicy, n.coreLogQueue, n.coreLogDest, p.app.Implementation, p.shard, n.workerRt)
		if err != nil {
			applicationCore.Close()
			return fmt.Errorf("replica %s (shard %s): %w", id, p.shard.Id, err)
		}
		n.replicas[id] = rep
		n.logger.Printf("Created replica %s (shard %s)", id, p.shard.Id)
	}

	// Close and delete replicas no longer assigned to this node. Deleting the
	// durable data is safe here (delete-last): the replica is gone from the
	// desired config, and replica ids are never reused, so a later recreate would
	// start fresh and catch up rather than read stale bytes.
	for id, rep := range n.replicas {
		if _, ok := desired[id]; ok {
			continue
		}
		n.logger.Printf("Removing replica %s (shard %s)", id, rep.shardId)
		n.closeReplicaLocked(rep)
		delete(n.replicas, id)
		n.dropReplicaData(id)
	}

	// Same for dormant replicas (e.g. an aborted split removing the children):
	// nothing to close, just the durable seed to drop.
	for id, d := range n.dormant {
		if _, ok := desired[id]; ok {
			continue
		}
		n.logger.Printf("Removing dormant replica %s (shard %s)", id, d.shardId)
		delete(n.dormant, id)
		n.dropReplicaData(id)
	}

	// Push each serving replica's shard state from the applied config. The phase
	// decides how a leader stamps updates (a splitting leader stamps every
	// proposed update with its shard key so the seeding pipeline can route entries
	// to children) and whether workers run. This is a lock-free store: it happens
	// in the same critical section that makes the config visible, so a new
	// proposal sees the new state at once.
	for id, rep := range n.replicas {
		p, ok := desired[id]
		if !ok {
			continue
		}
		rep.setPhase(p.shard.State)
	}

	return nil
}

// placement is one desired replica assignment on this node, with the config
// entities it derives from.
type placement struct {
	app     *cluster.Application
	shard   *cluster.Shard
	replica *cluster.Replica
}

// dormantReplica is a replica of an ACTIVATING shard: it exists in the config
// and owns durable Raft stores that the split seeding pipeline fills locally,
// but it runs no Raft and serves nothing until the split cutoff promotes it.
type dormantReplica struct {
	applicationName string
	shardId         string
	parentShardId   string
	replicaId       string
	coreType        CoreType

	// seeder is the write/read handle over this replica's durable stores,
	// shared between the splitter (writes) and observability (reads).
	seeder *raft.Seeder
}

// startSplitters launches a split seeding pipeline for every SPLITTING shard
// this node hosts a serving parent replica for, pairing it with the
// co-located dormant children from the applied config. Idempotent per config
// apply: it is only called after stopSplitters, so the map is empty.
func (n *Node) startSplitters() {
	n.splittersMu.Lock()
	defer n.splittersMu.Unlock()

	n.mu.RLock()
	clusterConfig := n.clusterConfig
	if clusterConfig == nil {
		n.mu.RUnlock()
		return
	}

	type pending struct {
		parent   *replica
		coreType CoreType
		factory  func(*cluster.Shard, *cluster.Replica) ApplicationCore
		children []*splitChild
	}
	var toStart []pending

	for _, a := range clusterConfig.Applications {
		descriptor, ok := n.coreDescriptors[a.Implementation]
		if !ok {
			continue
		}
		for _, shard := range a.Shards {
			if shard.State != cluster.ShardState_SHARD_STATE_SPLITTING {
				continue
			}
			var parent *replica
			for _, r := range n.replicas {
				if r.shardId == shard.Id {
					parent = r
					break
				}
			}
			if parent == nil {
				continue // this node hosts no parent replica
			}

			var children []*splitChild
			for _, ch := range a.Shards {
				if ch.ParentId != shard.Id || ch.State != cluster.ShardState_SHARD_STATE_ACTIVATING {
					continue
				}
				replicaSet := make([]raft.RaftServer, len(ch.Replicas))
				for i, r := range ch.Replicas {
					replicaSet[i] = raft.RaftServer{ReplicaId: r.Id, NodeId: r.NodeId}
				}
				for _, r := range ch.Replicas {
					if d, ok := n.dormant[r.Id]; ok {
						children = append(children, &splitChild{
							shard:      ch,
							replicaSet: replicaSet,
							dormant:    d,
						})
					}
				}
			}
			if len(children) == 0 {
				continue
			}
			toStart = append(toStart, pending{
				parent:   parent,
				coreType: descriptor.CoreType,
				factory:  descriptor.CoreFactoryFunc,
				children: children,
			})
		}
	}
	n.mu.RUnlock()

	for _, p := range toStart {
		childIds := make([]string, len(p.children))
		for i, ch := range p.children {
			childIds[i] = ch.dormant.replicaId
		}
		promote := func() error { return n.promoteSeededChildren(childIds) }
		sp := newSplitter(p.parent, p.coreType, p.children, p.factory, promote, n.logger)
		n.splitters[p.parent.replicaId] = sp
		sp.start()
		n.logger.Printf("Started split seeding of shard %s into %d children", p.parent.shardId, len(p.children))
	}
}

// promoteSeededChildren turns seeded dormant replicas into serving replicas
// in place: a regular Raft is constructed over the pre-baked stores (no
// Bootstrap; membership comes from the base snapshot metadata). Called by the
// splitter after cutoff finalization; idempotent (already-promoted or removed
// children are skipped). The cluster config still says ACTIVATING at this
// point — the split sequence's flip catches it up.
func (n *Node) promoteSeededChildren(childReplicaIds []string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	for _, id := range childReplicaIds {
		d, ok := n.dormant[id]
		if !ok {
			continue
		}

		shard, err := n.clusterConfig.GetShard(d.shardId)
		if err != nil {
			return fmt.Errorf("promoting replica %s: %w", id, err)
		}
		replicaEntry := replicaOf(shard, id)
		if replicaEntry == nil {
			return fmt.Errorf("promoting replica %s: not in shard %s config", id, d.shardId)
		}
		var descriptor ApplicationCoreDescriptor
		var implementation string
		found := false
		for _, a := range n.clusterConfig.Applications {
			if a.Name == d.applicationName {
				descriptor, found = n.coreDescriptors[a.Implementation], true
				implementation = a.Implementation
				break
			}
		}
		if !found {
			return fmt.Errorf("promoting replica %s: application %s not found", id, d.applicationName)
		}

		core := descriptor.CoreFactoryFunc(shard, replicaEntry)
		if err := validateCoreWorkers(core); err != nil {
			core.Close()
			return fmt.Errorf("promoting replica %s: %w", id, err)
		}

		raftStore, err := n.raftStores.ForReplica(id)
		if err != nil {
			core.Close()
			return fmt.Errorf("promoting replica %s: %w", id, err)
		}

		// The Seeder must be discarded before the live Raft is constructed.
		delete(n.dormant, id)

		rep, err := newReplica(n.baseDir, d.applicationName, d.shardId, id, n.nodeId, core, n.trans, raftStore, descriptor.CoreType.RestoreSnapshotOnStart(), n.nodeConfig.MaxUpdateTimeout, n.nodeConfig.SnapshotSessionTimeout, n.nodeConfig.raftTimeouts(), n.nodeConfig.CoreLogPolicy, n.coreLogQueue, n.coreLogDest, implementation, shard, n.workerRt)
		if err != nil {
			core.Close()
			return fmt.Errorf("promoting replica %s: %w", id, err)
		}
		n.replicas[id] = rep
		n.logger.Printf("Promoted seeded replica %s (shard %s)", id, d.shardId)
	}
	return nil
}

// stopSplitters stops every running split seeding pipeline and waits for them
// to exit. Progress is durable; a subsequent startSplitters resumes it.
func (n *Node) stopSplitters() {
	n.splittersMu.Lock()
	defer n.splittersMu.Unlock()

	for id, sp := range n.splitters {
		sp.stop()
		delete(n.splitters, id)
	}
}

// dropReplicaData deletes a replica's durable state: its Raft state (its prefix
// in the shared raft store, or its own store) and its snapshot directory. The
// replica's Raft must already be shut down. Failures are logged, not returned —
// leftover data of a removed replica is unreachable (ids are never reused).
func (n *Node) dropReplicaData(id string) {
	if err := n.raftStores.Drop(id); err != nil {
		n.logger.Printf("error dropping raft data for replica %s: %v", id, err)
	}
	if err := os.RemoveAll(filepath.Join(n.baseDir, "snapshots", id)); err != nil {
		n.logger.Printf("error removing snapshots for replica %s: %v", id, err)
	}
}

// startReconciler launches the background loop that periodically converges Raft
// group membership to the cluster config. Stop cancels it.
func (n *Node) startReconciler() {
	ctx, cancel := context.WithCancel(context.Background())
	n.reconcilerCancel = cancel
	n.reconcilerDone = make(chan struct{})

	go func() {
		defer close(n.reconcilerDone)

		ticker := time.NewTicker(n.nodeConfig.MembershipReconcileInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				n.reconcileRaftMembership()
			}
		}
	}()
}

// lagLabels identifies a replica in the per-replica lag metric. The node id is
// constant for a given node, so it is not part of the key.
type lagLabels struct {
	application string
	shard       string
	replica     string
}

// startMetricsSampler launches the background loop that periodically publishes
// per-replica gauge metrics derived from live Raft state (commit lag). Stop
// cancels it.
func (n *Node) startMetricsSampler() {
	ctx, cancel := context.WithCancel(context.Background())
	n.metricsSamplerCancel = cancel
	n.metricsSamplerDone = make(chan struct{})

	go func() {
		defer close(n.metricsSamplerDone)

		ticker := time.NewTicker(n.nodeConfig.MetricsSampleInterval)
		defer ticker.Stop()

		// Replicas we published a series for last tick, so we can drop the series
		// for replicas this node no longer hosts (splits, moves, removals).
		published := map[lagLabels]struct{}{}
		for {
			select {
			case <-ctx.Done():
				// Clear this node's series on shutdown.
				for l := range published {
					replicaCommitLag.DeleteLabelValues(n.nodeId, l.application, l.shard, l.replica)
				}
				return
			case <-ticker.C:
				published = n.sampleReplicaLag(published)
			}
		}
	}()
}

// replicaLagSample is one replica's published lag together with its labels.
type replicaLagSample struct {
	labels lagLabels
	lag    uint64
}

// sampleReplicaLag reads the commit lag of every serving replica this node
// hosts, publishes it, and drops the series for any replica present in prev but
// gone now. It returns the set of replicas published this tick.
func (n *Node) sampleReplicaLag(prev map[lagLabels]struct{}) map[lagLabels]struct{} {
	n.mu.RLock()
	replicas := make([]*replica, 0, len(n.replicas))
	for _, r := range n.replicas {
		replicas = append(replicas, r)
	}
	n.mu.RUnlock()

	samples := make([]replicaLagSample, 0, len(replicas))
	for _, r := range replicas {
		stats := r.GetRaftStats()
		// AppliedIndex never exceeds CommitIndex in Raft, but guard against a
		// transient/observed inversion so the gauge never goes negative.
		var lag uint64
		if stats.CommitIndex > stats.AppliedIndex {
			lag = stats.CommitIndex - stats.AppliedIndex
		}
		samples = append(samples, replicaLagSample{
			labels: lagLabels{application: r.applicationName, shard: r.shardId, replica: r.replicaId},
			lag:    lag,
		})
	}

	return publishReplicaLag(n.nodeId, samples, prev)
}

// publishReplicaLag sets the lag gauge for each sample and deletes the series
// for any replica in prev that is not in samples (so a replica this node no
// longer hosts stops reporting). It returns the set published this tick.
func publishReplicaLag(nodeId string, samples []replicaLagSample, prev map[lagLabels]struct{}) map[lagLabels]struct{} {
	current := make(map[lagLabels]struct{}, len(samples))
	for _, s := range samples {
		replicaCommitLag.WithLabelValues(nodeId, s.labels.application, s.labels.shard, s.labels.replica).Set(float64(s.lag))
		current[s.labels] = struct{}{}
	}

	for l := range prev {
		if _, ok := current[l]; !ok {
			replicaCommitLag.DeleteLabelValues(nodeId, l.application, l.shard, l.replica)
		}
	}
	return current
}

// reconcileRaftMembership brings each shard this node currently LEADS into
// agreement with the desired cluster config: it adds voters that the config lists
// but the Raft group is missing, and removes servers the group has but the config
// no longer lists. Only the leader can change membership, so this is a no-op on
// followers; it is idempotent and safe to call repeatedly and from every node.
//
// The slow Raft membership RPCs run without holding n.mu: leaders and their
// desired member sets are snapshotted under a brief read lock first.
func (n *Node) reconcileRaftMembership() {
	type task struct {
		r       *replica
		desired map[string]string // replicaId -> nodeId
	}

	n.mu.RLock()
	var tasks []task
	for _, r := range n.replicas {
		if !r.IsLeader() {
			continue
		}
		s, err := n.clusterConfig.GetShard(r.shardId)
		if err != nil {
			continue
		}
		desired := make(map[string]string, len(s.Replicas))
		for _, rep := range s.Replicas {
			desired[rep.Id] = rep.NodeId
		}
		tasks = append(tasks, task{r: r, desired: desired})
	}
	n.mu.RUnlock()

	for _, t := range tasks {
		actual, err := t.r.GetConfiguration()
		if err != nil {
			continue
		}

		actualSet := make(map[string]bool, len(actual))
		for _, s := range actual {
			actualSet[s.ReplicaId] = true
		}

		// Add voters that should be members but aren't yet.
		for id, nodeId := range t.desired {
			if !actualSet[id] {
				if err := t.r.AddVoter(id, nodeId); err != nil {
					n.logger.Printf("reconcile: AddVoter(%s) on %s: %v", id, t.r.replicaId, err)
				}
			}
		}

		// Remove servers no longer in the config. Never remove self here — a leader
		// is handed off (LeadershipTransfer) before it is removed.
		for _, s := range actual {
			if _, ok := t.desired[s.ReplicaId]; ok {
				continue
			}
			if s.ReplicaId == t.r.replicaId {
				continue
			}
			if err := t.r.RemoveServer(s.ReplicaId); err != nil {
				n.logger.Printf("reconcile: RemoveServer(%s) on %s: %v", s.ReplicaId, t.r.replicaId, err)
			}
		}
	}
}

// bootstrapShards bootstraps the Raft groups for replicas owned by this node. It
// must be called with n.mu held (see Start).
func (n *Node) bootstrapShards() error {
	clusterConfig := n.clusterConfig

	for _, r := range n.replicas {
		s, err := clusterConfig.GetShard(r.shardId)
		if err != nil {
			return err
		}

		// A Raft group must be bootstrapped exactly once, so only the shard's first
		// replica does it (a deterministic choice every node agrees on); the other
		// replicas join once they receive Raft messages from the leader.
		if s.Replicas[0].NodeId == n.nodeId {
			// Skip if this replica already has persisted Raft state.
			if !r.IsBootstrapped() {
				// The bootstrap configuration is the full set of replicas in the shard.
				// The Raft server address is the node id; the transport resolves it to
				// an actual network address via the cluster config.
				servers := make([]raft.RaftServer, len(s.Replicas))
				for i, r := range s.Replicas {
					servers[i] = raft.RaftServer{
						ReplicaId: r.Id,
						NodeId:    r.NodeId,
					}
				}
				r.Bootstrap(servers)
			}
		}
	}

	return nil
}

// isShardFrozenError reports whether err indicates the target shard was frozen
// by a split cutoff — locally (errShardFrozen) or returned by a forwarded-to
// node over the transport (matched on the message, like errLeaderUnknown).
func isShardFrozenError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errShardFrozen) {
		return true
	}
	msg := err.Error()
	if st, ok := status.FromError(err); ok {
		msg = st.Message()
	}
	return strings.Contains(msg, errShardFrozen.Error())
}

// isUnavailableError reports whether err is a gRPC "unavailable" status, i.e. the
// forwarded-to node could not be reached and forwarding should wait for a new
// leader before retrying.
func isUnavailableError(err error) bool {
	if st, ok := status.FromError(err); ok {
		return st.Code() == codes.Unavailable
	}
	return false
}

// NewNode creates a Node backed by baseDir. Identity and config are discovered
// from disk. config/node.json is the provisioning marker: when it is present the
// node loads its applied cluster config (config/cluster.json) and runs as that node.
// When it is absent the node comes up UNPROVISIONED and serves only Bootstrap, which
// assigns its identity and installs the initial config. It sets up the Raft
// stores (NodeConfig.RaftStore; durable on disk except RaftStoreInMemory): a
// per-node store is opened here, per-replica ones when each replica is created.
// Call Start to load replicas and begin serving.
//
// Non-positive nodeConfig fields are replaced by their defaults, so a hand-built
// NodeConfig never has to set every knob.
func NewNode(baseDir string, coreDescriptors ApplicationCoreDescriptors, nodeConfig NodeConfig, trans transport.DataPlane) (*Node, error) {
	nodeConfig = nodeConfig.withDefaults()
	if err := nodeConfig.validate(); err != nil {
		return nil, fmt.Errorf("invalid node config: %w", err)
	}

	for name, d := range coreDescriptors {
		switch d.CoreType {
		case CoreTypeInMemory, CoreTypePersistedShared, CoreTypePersistedExclusive:
		default:
			return nil, fmt.Errorf("core descriptor %s: invalid CoreType %v (must be declared explicitly)", name, d.CoreType)
		}
	}

	raftStores, err := raft.OpenStores(filepath.Join(baseDir, "raft"), nodeConfig.RaftStore)
	if err != nil {
		return nil, err
	}

	// config/node.json is the provisioning commit marker. Its presence means the
	// node was bootstrapped: load the applied config, which must exist. Its absence
	// means unprovisioned — ignore any orphan cluster.json left by a bootstrap that
	// crashed before writing the identity; Bootstrap will rewrite both.
	persistedId, hasId, err := readNodeIdentity(baseDir)
	if err != nil {
		return nil, err
	}

	var effectiveConfig *cluster.Config
	if hasId {
		effectiveConfig, err = loadConfig(clusterConfigPath(baseDir))
		if err != nil {
			return nil, err
		}
		if effectiveConfig == nil {
			return nil, fmt.Errorf("node identity present but no cluster config at %s", clusterConfigPath(baseDir))
		}
		for _, a := range effectiveConfig.GetApplications() {
			if _, ok := coreDescriptors[a.Implementation]; !ok {
				return nil, fmt.Errorf("no core implementation registered for %s", a.Implementation)
			}
		}
	}

	coreLogDest := nodeConfig.CoreLogDestination
	if coreLogDest == nil {
		coreLogDest = discardHandler{}
	}

	node := &Node{
		baseDir:         baseDir,
		nodeId:          persistedId,
		coreDescriptors: coreDescriptors,
		clusterConfig:   effectiveConfig,
		router:          NewRouter(effectiveConfig),
		nodeState:       NodeStateInitial,
		replicas:        make(map[string]*replica),
		dormant:         make(map[string]*dormantReplica),
		splitters:       make(map[string]*splitter),
		trans:           trans,
		raftStores:      raftStores,
		nodeConfig:      nodeConfig,
		coreLogDest:     coreLogDest,
		coreLogQueue:    newCoreLogQueue(coreLogDest, 0),
		logger:          log.New(os.Stderr, fmt.Sprintf("[%s] ", persistedId), log.LstdFlags),
	}

	node.workerRt = node.newWorkerRuntime()

	// Default config persistence: atomic write to the node's config path. Tests
	// override this to simulate a persist failure.
	node.persistConfig = func(config *cluster.Config) error {
		return cluster.WriteConfigToFile(config, clusterConfigPath(baseDir))
	}

	// A provisioned node exists but is not serving yet; publish 0 so the gauge has
	// a series from process start. (An unprovisioned node has no id to label yet.)
	node.setReadyMetric(false)

	return node, nil
}

// clusterConfigPath returns the path of the node's persisted applied cluster
// config within its data dir.
func clusterConfigPath(baseDir string) string {
	return filepath.Join(baseDir, "config", "cluster.json")
}

// loadConfig returns the node's persisted cluster config, or (nil, nil) when no
// config has been persisted yet (the node is unprovisioned and awaits Bootstrap).
// A persisted config/cluster.json is authoritative: it is how a node resumes the
// config it last applied across restarts.
func loadConfig(path string) (*cluster.Config, error) {
	_, err := os.Stat(path)
	switch {
	case err == nil:
		return cluster.LoadConfigFromFile(path)
	case errors.Is(err, os.ErrNotExist):
		return nil, nil
	default:
		return nil, err
	}
}

// nodeIdentity is the node's stable local identity, persisted in config/node.json.
type nodeIdentity struct {
	NodeId  string `json:"node_id"`
	Version int    `json:"version"`
}

func nodeIdentityPath(baseDir string) string {
	return filepath.Join(baseDir, "config", "node.json")
}

// readNodeIdentity reads the persisted node id, reporting whether node.json exists.
func readNodeIdentity(baseDir string) (string, bool, error) {
	data, err := os.ReadFile(nodeIdentityPath(baseDir))
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	var id nodeIdentity
	if err := json.Unmarshal(data, &id); err != nil {
		return "", false, err
	}
	return id.NodeId, true, nil
}

// writeNodeIdentity persists the node id to config/node.json.
func writeNodeIdentity(baseDir string, nodeId string) error {
	if err := os.MkdirAll(filepath.Join(baseDir, "config"), 0755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(nodeIdentity{NodeId: nodeId, Version: 1}, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(nodeIdentityPath(baseDir), data, 0644)
}
