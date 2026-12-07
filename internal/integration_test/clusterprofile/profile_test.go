// Package clusterprofile is a manual CPU-profiling harness, not a regression
// test: it runs a multi-node, multi-shard Monstera cluster in one process (real
// Raft, real Badger, real transport over loopback), idle or under paced load,
// and writes a CPU profile of the measurement window only.
//
//	MONSTERA_PROFILE_MODE=idle|load go test -run TestClusterProfile -v -count=1 -timeout 30m \
//	    ./internal/integration_test/clusterprofile
//
// It is skipped unless MONSTERA_PROFILE_MODE is set. Knobs (environment):
//
//	MONSTERA_PROFILE_RAFT_STORE BadgerPerNode (default) | BadgerPerReplica | RaftWal
//	MONSTERA_PROFILE_ELECTION_TIMEOUT / _HEARTBEAT_TIMEOUT / _COMMIT_TIMEOUT / _LEADER_LEASE_TIMEOUT
//	                            NodeConfig Raft timers (defaults: 2s / 2s / 250ms / 500ms)
//	MONSTERA_PROFILE_NODES      node count (5)
//	MONSTERA_PROFILE_SHARDS     shard count (120)
//	MONSTERA_PROFILE_REPLICAS   replicas per shard (3)
//	MONSTERA_PROFILE_CLIENTS    independent Monstera clients, i.e. gateways/workers (4)
//	MONSTERA_PROFILE_DURATION   measurement window (30s)
//	MONSTERA_PROFILE_RATE       load mode: total ops/s across all clients (4000)
//	MONSTERA_PROFILE_WORKERS    load mode: concurrent callers per client (32)
//	MONSTERA_PROFILE_PAYLOAD    load mode: update value bytes (256)
//	MONSTERA_PROFILE_READ_PCT   load mode: percentage of ops that are reads (50)
//	MONSTERA_PROFILE_OUT        output dir for profiles (default: temp dir)
//	MONSTERA_PROFILE_TAG        suffix for the output file names
package clusterprofile

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/internal/integration_test/testcore"
	"github.com/evrblk/monstera/internal/integration_test/testutils"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/transport"
	"github.com/evrblk/monstera/transport/grpc"
)

func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			panic(fmt.Sprintf("%s: %v", name, err))
		}
		return n
	}
	return def
}

func envDuration(name string, def time.Duration) time.Duration {
	if v := os.Getenv(name); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			panic(fmt.Sprintf("%s: %v", name, err))
		}
		return d
	}
	return def
}

type server interface {
	Serve(address string) error
	Stop()
}

// parseRaftStore maps the name of a monstera.RaftStoreType to its value.
func parseRaftStore(name string) monstera.RaftStoreType {
	for _, t := range []monstera.RaftStoreType{monstera.RaftStoreBadgerPerNode, monstera.RaftStoreBadgerPerReplica, monstera.RaftStoreRaftWal} {
		if name == "" && t == monstera.RaftStoreBadgerPerNode || name == t.String() {
			return t
		}
	}
	panic("unknown MONSTERA_PROFILE_RAFT_STORE " + name)
}

// buildConfig lays out `shards` shards over the 32-bit keyspace, each with
// `replicas` replicas placed round-robin over the nodes.
func buildConfig(t *testing.T, addrs []string, shards, replicas int) (*cluster.Config, []string) {
	t.Helper()
	c := cluster.CreateEmptyConfig()
	ids := make([]string, len(addrs))
	for i, addr := range addrs {
		ids[i] = fmt.Sprintf("node_%d", i+1)
		_, err := c.CreateNode(ids[i], addr)
		require.NoError(t, err)
	}
	app, err := c.CreateApplication("Core", "Core", int32(replicas))
	require.NoError(t, err)

	const space = uint64(1) << 32
	for i := 0; i < shards; i++ {
		lo := cluster.ShardKey(space * uint64(i) / uint64(shards))
		hi := cluster.ShardKey(space*uint64(i+1)/uint64(shards) - 1)
		s, err := c.CreateShard(app.Name, lo, hi, "")
		require.NoError(t, err)
		for r := 0; r < replicas; r++ {
			_, err := c.CreateReplica(app.Name, s.Id, ids[(i+r)%len(ids)])
			require.NoError(t, err)
		}
	}
	require.NoError(t, c.Validate())
	return c, ids
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func TestClusterProfile(t *testing.T) {
	mode := os.Getenv("MONSTERA_PROFILE_MODE")
	if mode == "" {
		t.Skip("manual profiling harness; set MONSTERA_PROFILE_MODE=idle|load")
	}
	require.Contains(t, []string{"idle", "load"}, mode)

	nodeConfig := monstera.DefaultMonsteraNodeConfig
	nodeConfig.RaftStore = parseRaftStore(os.Getenv("MONSTERA_PROFILE_RAFT_STORE"))
	nodeConfig.RaftElectionTimeout = envDuration("MONSTERA_PROFILE_ELECTION_TIMEOUT", nodeConfig.RaftElectionTimeout)
	nodeConfig.RaftHeartbeatTimeout = envDuration("MONSTERA_PROFILE_HEARTBEAT_TIMEOUT", nodeConfig.RaftHeartbeatTimeout)
	nodeConfig.RaftCommitTimeout = envDuration("MONSTERA_PROFILE_COMMIT_TIMEOUT", nodeConfig.RaftCommitTimeout)
	nodeConfig.RaftLeaderLeaseTimeout = envDuration("MONSTERA_PROFILE_LEADER_LEASE_TIMEOUT", nodeConfig.RaftLeaderLeaseTimeout)
	nodes := envInt("MONSTERA_PROFILE_NODES", 5)
	shards := envInt("MONSTERA_PROFILE_SHARDS", 120)
	replicas := envInt("MONSTERA_PROFILE_REPLICAS", 3)
	clients := envInt("MONSTERA_PROFILE_CLIENTS", 4)
	window := envDuration("MONSTERA_PROFILE_DURATION", 30*time.Second)
	rate := envInt("MONSTERA_PROFILE_RATE", 4000)
	workers := envInt("MONSTERA_PROFILE_WORKERS", 32)
	payload := envInt("MONSTERA_PROFILE_PAYLOAD", 256)
	readPct := envInt("MONSTERA_PROFILE_READ_PCT", 50)
	outDir := os.Getenv("MONSTERA_PROFILE_OUT")
	if outDir == "" {
		outDir = t.TempDir()
	}
	require.NoError(t, os.MkdirAll(outDir, 0o755))
	tag := os.Getenv("MONSTERA_PROFILE_TAG")
	prefix := filepath.Join(outDir, fmt.Sprintf("%s_%v%s", mode, nodeConfig.RaftStore, tag))

	// ---- start the cluster ----
	addrs := testutils.FreeAddrs(t, nodes)
	cfg, ids := buildConfig(t, addrs, shards, replicas)

	var runningNodes []*monstera.Node
	var servers []server
	for i := range addrs {
		dir := t.TempDir()
		st, err := store.NewBadgerStore(store.DefaultOptions(filepath.Join(dir, "cores")))
		require.NoError(t, err)
		t.Cleanup(st.Close)

		node, err := monstera.NewNode(dir, testcore.SharedPlaygroundDescriptors(st), nodeConfig, grpc.NewDataPlaneClient())
		require.NoError(t, err)
		node.Start()
		srv := server(grpc.NewGrpcServer(node))
		go func() { _ = srv.Serve(addrs[i]) }()
		runningNodes = append(runningNodes, node)
		servers = append(servers, srv)
	}
	t.Cleanup(func() {
		for _, n := range runningNodes {
			n.Stop()
		}
		for _, s := range servers {
			s.Stop()
		}
	})
	for _, a := range addrs {
		testutils.WaitForListen(t, a)
	}

	admin := transport.AdminPlane(grpc.NewAdminClient())
	t.Cleanup(func() { _ = admin.Close() })
	for i, id := range ids {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		require.NoErrorf(t, admin.Bootstrap(ctx, addrs[i], id, cfg), "bootstrap %s", id)
		cancel()
	}

	// ---- wait until every shard has a leader ----
	require.Eventually(t, func() bool {
		leaders := 0
		for _, a := range addrs {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			states, err := admin.ListReplicaStates(ctx, a)
			cancel()
			if err != nil {
				return false
			}
			for _, st := range states {
				if st.RaftState == transport.RaftStateLeader {
					leaders++
				}
			}
		}
		return leaders == shards
	}, 5*time.Minute, time.Second, "not every shard elected a leader")

	// ---- clients (stand-ins for gateways and workers) ----
	ctx, cancelClients := context.WithCancel(context.Background())
	var stubs []*testcore.PlaygroundApiMonsteraStub
	for i := 0; i < clients; i++ {
		c := monstera.NewMonsteraClient(monstera.NewStaticClusterConfigProvider(cfg), grpc.NewDataPlaneClient(), monstera.DefaultClientConfig())
		require.NoError(t, c.Start(ctx))
		t.Cleanup(c.Stop)
		stubs = append(stubs, testcore.NewPlaygroundApiMonsteraStub(c))
	}
	t.Cleanup(cancelClients)

	// Let leader discovery and the first membership reconcile rounds settle.
	time.Sleep(8 * time.Second)

	value := strings.Repeat("v", payload)
	var ops, opErrors atomic.Int64
	var latMu sync.Mutex
	var readLat, updateLat []time.Duration

	runLoad := func(stop <-chan struct{}) *sync.WaitGroup {
		var wg sync.WaitGroup
		perWorker := float64(rate) / float64(clients*workers)
		period := time.Duration(float64(time.Second) / perWorker)
		for ci := range stubs {
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(stub *testcore.PlaygroundApiMonsteraStub, seed uint64) {
					defer wg.Done()
					rng := rand.New(rand.NewPCG(seed, seed))
					next := time.Now().Add(time.Duration(rng.Int64N(int64(period))))
					for {
						select {
						case <-stop:
							return
						case <-time.After(time.Until(next)):
						}
						next = next.Add(period)
						key := rng.Uint64()
						octx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						var err error
						isRead := rng.IntN(100) < readPct
						begin := time.Now()
						if isRead {
							_, err = stub.Read(octx, key)
						} else {
							_, err = stub.Update(octx, key, value)
						}
						took := time.Since(begin)
						cancel()
						latMu.Lock()
						if isRead {
							readLat = append(readLat, took)
						} else {
							updateLat = append(updateLat, took)
						}
						latMu.Unlock()
						ops.Add(1)
						if err != nil {
							opErrors.Add(1)
						}
					}
				}(stubs[ci], uint64(ci*1000+w+1))
			}
		}
		return &wg
	}

	// ---- warm up (load only), then measure ----
	if mode == "load" {
		stop := make(chan struct{})
		wg := runLoad(stop)
		time.Sleep(10 * time.Second)
		close(stop)
		wg.Wait()
		ops.Store(0)
		opErrors.Store(0)
		latMu.Lock()
		readLat, updateLat = nil, nil
		latMu.Unlock()
	}

	runtime.GC()
	var ms0, ms1 runtime.MemStats
	runtime.ReadMemStats(&ms0)

	cpuFile, err := os.Create(prefix + ".cpu.pprof")
	require.NoError(t, err)
	runtime.SetCPUProfileRate(1000)
	require.NoError(t, pprof.StartCPUProfile(cpuFile))

	stop := make(chan struct{})
	var wg *sync.WaitGroup
	cpu0, wall0 := cpuTime(), time.Now()
	if mode == "load" {
		wg = runLoad(stop)
	}
	time.Sleep(window)
	close(stop)
	if wg != nil {
		wg.Wait()
	}
	cpu, wall := cpuTime()-cpu0, time.Since(wall0)

	pprof.StopCPUProfile()
	require.NoError(t, cpuFile.Close())
	runtime.ReadMemStats(&ms1)

	gf, err := os.Create(prefix + ".goroutines.txt")
	require.NoError(t, err)
	require.NoError(t, pprof.Lookup("goroutine").WriteTo(gf, 1))
	require.NoError(t, gf.Close())

	replicasPerNode := shards * replicas / nodes
	t.Logf("RESULT mode=%s raft-store=%v election=%s heartbeat=%s commit=%s nodes=%d shards=%d replicas=%d (~%d raft groups/node) clients=%d window=%s",
		mode, nodeConfig.RaftStore, nodeConfig.RaftElectionTimeout, nodeConfig.RaftHeartbeatTimeout, nodeConfig.RaftCommitTimeout,
		nodes, shards, replicas, replicasPerNode, clients, wall.Round(time.Millisecond))
	t.Logf("RESULT cpu=%.2fs  cores=%.3f  goroutines=%d  alloc=%.1f MB/s  gcs=%d",
		cpu.Seconds(), cpu.Seconds()/wall.Seconds(), runtime.NumGoroutine(),
		float64(ms1.TotalAlloc-ms0.TotalAlloc)/1e6/wall.Seconds(), ms1.NumGC-ms0.NumGC)
	if mode == "load" {
		n := ops.Load()
		t.Logf("RESULT ops=%d (%.0f/s) errors=%d  cpu-us/op=%.1f", n, float64(n)/wall.Seconds(), opErrors.Load(),
			float64(cpu.Microseconds())/float64(max(n, 1)))
	}
	if mode == "load" {
		latMu.Lock()
		for _, kv := range []struct {
			name string
			lat  []time.Duration
		}{{"read", readLat}, {"update", updateLat}} {
			sort.Slice(kv.lat, func(i, j int) bool { return kv.lat[i] < kv.lat[j] })
			if len(kv.lat) == 0 {
				continue
			}
			q := func(p float64) time.Duration {
				return kv.lat[int(float64(len(kv.lat)-1)*p)].Round(10 * time.Microsecond)
			}
			t.Logf("RESULT latency %-6s n=%d p50=%s p90=%s p99=%s max=%s", kv.name, len(kv.lat), q(0.5), q(0.9), q(0.99), q(1))
		}
		latMu.Unlock()
	}
	t.Logf("RESULT profile: %s.cpu.pprof", prefix)
}
