package raft

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	hraft "github.com/hashicorp/raft"

	"github.com/evrblk/monstera/internal/raft/raftpb"
	"github.com/evrblk/monstera/transport"
)

type RaftState uint32

const (
	Follower RaftState = iota
	Candidate
	Leader
	Shutdown
)

func (s RaftState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	case Shutdown:
		return "Shutdown"
	default:
		return "Unknown"
	}
}

// defaultSnapshotSessionTimeout is the fallback InstallSnapshot inactivity
// deadline used when NewRaft is given a non-positive value. In production the
// value comes from NodeConfig.SnapshotSessionTimeout; this only guards direct
// callers (e.g. tests). See snapshotSession for what the deadline protects
// against: hraft's snapshot install runs on the main Raft goroutine and blocks
// it reading the pipe, so a leader that vanishes mid-transfer would otherwise
// wedge the follower forever. The deadline is extended on every chunk, so it
// never aborts a legitimately streaming (even very large) snapshot.
const defaultSnapshotSessionTimeout = 30 * time.Second

var (
	errSnapshotSessionTimeout    = errors.New("install snapshot session timed out")
	errSnapshotSessionSuperseded = errors.New("install snapshot session superseded by a new session")
)

type snapshotSessionResult struct {
	resp *hraft.InstallSnapshotResponse
	err  error
}

// snapshotSession tracks one in-flight InstallSnapshot transfer. All fields are
// guarded by Raft.snapshotSessionMu except resultCh (a buffered hand-off from
// the install goroutine) and pipeWriter (whose own methods are goroutine-safe).
type snapshotSession struct {
	// id distinguishes this session from earlier ones on the same follower; the
	// sender echoes it on every chunk so stray chunks from a superseded session
	// are rejected rather than written into this session's pipe.
	id            uint64
	pipeWriter    *io.PipeWriter
	expectedSize  int64
	bytesReceived int64
	resultCh      chan snapshotSessionResult
	startTime     time.Time

	// closed is set once the session is finished or abandoned, so the deadline
	// timer and racing chunk handlers stop touching it.
	closed bool
	// timer fires the inactivity deadline; deadline is the current absolute
	// deadline, pushed forward on each chunk so a fired-but-superseded timer
	// reschedules instead of abandoning a session that just made progress.
	timer    *time.Timer
	deadline time.Time
}

// Raft wraps the HashiCorp Raft implementation. Its log and stable state live in a
// ReplicaStore.
type Raft struct {
	hraft *hraft.Raft
	fsm   *fsmAdapter
	// leaderCommit is what leaders have told this replica about their commit
	// index; see CaughtUp.
	leaderCommit leaderCommit
	store        ReplicaStore
	hfss         *hraft.FileSnapshotStore
	transport    *RaftTransport

	// nodeId, applicationName, shardId and replicaId identify this replica in
	// metrics.
	nodeId          string
	applicationName string
	shardId         string
	replicaId       string

	// snapshotSessionMu guards snapshotSession, snapshotSessionSeq, and the mutable
	// fields of the current session.
	snapshotSessionMu  sync.Mutex
	snapshotSession    *snapshotSession
	snapshotSessionSeq uint64
	// snapshotSessionTimeout is the per-session inactivity deadline (see
	// defaultSnapshotSessionTimeout).
	snapshotSessionTimeout time.Duration

	// updateTimeout bounds how long r.hraft.Apply waits for the leader loop to
	// accept a log entry (enqueue it). It does not bound the commit: waiting
	// for the entry to be committed and applied ends only when it is, or when
	// leadership is lost.
	updateTimeout time.Duration
}

func (r *Raft) TriggerSnapshot() {
	r.hraft.Snapshot()
}

// SnapshotMetadata describes a stored Raft snapshot. It is a library-agnostic
// view of the underlying snapshot metadata so callers outside this package do
// not depend on the concrete Raft implementation.
type SnapshotMetadata struct {
	Id    string
	Index uint64
	Term  uint64
	Size  int64
}

func (r *Raft) ListSnapshots() ([]SnapshotMetadata, error) {
	metas, err := r.hfss.List()
	if err != nil {
		return nil, err
	}

	result := make([]SnapshotMetadata, len(metas))
	for i, m := range metas {
		result[i] = SnapshotMetadata{
			Id:    m.ID,
			Index: m.Index,
			Term:  m.Term,
			Size:  m.Size,
		}
	}
	return result, nil
}

// ErrNoSnapshot is returned by OpenLatestSnapshot when the replica has no
// stored snapshots.
var ErrNoSnapshot = errors.New("no snapshots stored")

// TakeAndOpenSnapshot triggers a user snapshot and opens it for reading. If
// there is nothing new to snapshot, the latest stored snapshot is opened
// instead (its index is an equally valid base). The FSM's Snapshot() is
// serialized with applies on the Raft FSM goroutine by hashicorp/raft itself,
// so this is safe to call from any goroutine. The caller must Close the
// returned reader.
//
// This is the base-snapshot source for shard-split seeding.
func (r *Raft) TakeAndOpenSnapshot() (SnapshotMetadata, io.ReadCloser, error) {
	f := r.hraft.Snapshot()
	if err := f.Error(); err != nil {
		if errors.Is(err, hraft.ErrNothingNewToSnapshot) {
			return r.OpenLatestSnapshot()
		}
		return SnapshotMetadata{}, nil, err
	}

	meta, rc, err := f.Open()
	if err != nil {
		return SnapshotMetadata{}, nil, err
	}
	return SnapshotMetadata{
		Id:    meta.ID,
		Index: meta.Index,
		Term:  meta.Term,
		Size:  meta.Size,
	}, rc, nil
}

// OpenLatestSnapshot opens the most recent stored snapshot for reading. The
// caller must Close the returned reader.
func (r *Raft) OpenLatestSnapshot() (SnapshotMetadata, io.ReadCloser, error) {
	metas, err := r.hfss.List()
	if err != nil {
		return SnapshotMetadata{}, nil, err
	}
	if len(metas) == 0 {
		return SnapshotMetadata{}, nil, ErrNoSnapshot
	}

	// List returns snapshots sorted newest first.
	meta := metas[0]
	_, rc, err := r.hfss.Open(meta.ID)
	if err != nil {
		return SnapshotMetadata{}, nil, err
	}
	return SnapshotMetadata{
		Id:    meta.ID,
		Index: meta.Index,
		Term:  meta.Term,
		Size:  meta.Size,
	}, rc, nil
}

// LogEntry is a library-agnostic view of one Raft log entry, used by the
// shard-split seeder to copy a parent's committed entries into its dormant
// children.
type LogEntry struct {
	Index uint64
	// IsCommand is true for application commands (the entry's Data is the
	// replicated command bytes) and false for raft-internal entries
	// (membership changes, barriers, noops), whose payload is meaningless to
	// the application and which the seeder copies as framework NOOPs.
	IsCommand bool
	Data      []byte
}

// ErrLogEntryNotFound is returned by GetLogEntry for an index that is not in
// the log store (typically truncated by log compaction).
var ErrLogEntryNotFound = errors.New("log entry not found")

// GetLogEntry reads one entry from this replica's log store. Only entries at
// or below the applied index are meaningful to copy (they are committed);
// entries truncated by log compaction return ErrLogEntryNotFound, in which
// case the seeder restarts from a fresh snapshot.
func (r *Raft) GetLogEntry(index uint64) (LogEntry, error) {
	return getLogEntry(r.store.Log, index)
}

// getLogEntry reads one entry from a log store, reporting an index outside the
// log's current bounds as ErrLogEntryNotFound. The bounds are checked here
// because not every log store refuses to read below the first index after a
// compaction: raft-wal can still serve an entry from a segment that holds live
// entries as well, and hashicorp/raft itself never asks for such an index.
func getLogEntry(logs hraft.LogStore, index uint64) (LogEntry, error) {
	first, err := logs.FirstIndex()
	if err != nil {
		return LogEntry{}, err
	}
	last, err := logs.LastIndex()
	if err != nil {
		return LogEntry{}, err
	}
	if first == 0 || index < first || index > last {
		return LogEntry{}, ErrLogEntryNotFound
	}

	var l hraft.Log
	if err := logs.GetLog(index, &l); err != nil {
		if errors.Is(err, hraft.ErrLogNotFound) {
			return LogEntry{}, ErrLogEntryNotFound
		}
		return LogEntry{}, err
	}
	return LogEntry{
		Index:     l.Index,
		IsCommand: l.Type == hraft.LogCommand,
		Data:      l.Data,
	}, nil
}

func (r *Raft) LeadershipTransfer() error {
	return r.hraft.LeadershipTransfer().Error()
}

func (r *Raft) IsBootstrapped() bool {
	ok, err := hraft.HasExistingState(r.store.Log, r.store.Stable, r.hfss)
	if err != nil {
		panic(err)
	}
	return ok
}

// Update proposes request and waits until it is committed and applied. The
// update timeout bounds only how long the leader loop may take to accept the
// entry, not the commit: the call can block until the entry commits or
// leadership is lost.
func (r *Raft) Update(request []byte) (any, error) {
	// TODO retry
	// TODO what if FSM panics?
	return r.Enqueue(request, r.updateTimeout).Wait()
}

func (r *Raft) Close() error {
	// Shutdown the Raft node
	f := r.hraft.Shutdown()
	return f.Error()
}

// RaftStats is a library-agnostic snapshot of a replica's Raft state, used for
// health and monitoring. Most fields are standard Raft concepts (term, log and
// commit/apply indexes, snapshot index/term, membership). FSMPending and
// LastContact are not part of the Raft paper but are generic operational
// signals any implementation can supply.
type RaftStats struct {
	// State is the current role of this replica in its Raft group.
	State RaftState
	// Term is the current Raft term.
	Term uint64
	// LastLogIndex and LastLogTerm describe the last entry in the local log.
	LastLogIndex uint64
	LastLogTerm  uint64
	// CommitIndex is the highest log index known to be committed.
	CommitIndex uint64
	// AppliedIndex is the highest log index applied to the FSM.
	AppliedIndex uint64
	// FSMPending is the number of committed entries queued to apply to the FSM.
	FSMPending uint64
	// LastSnapshotIndex and LastSnapshotTerm describe the most recent snapshot.
	LastSnapshotIndex uint64
	LastSnapshotTerm  uint64
	// NumPeers is the number of other voting members in the group.
	NumPeers int
	// LastContact is the time since this replica last heard from the leader. It
	// is 0 on the leader itself, and -1 when there has been no contact yet.
	LastContact time.Duration
}

func (r *Raft) GetRaftStats() RaftStats {
	s := r.hraft.Stats()
	return RaftStats{
		State:             r.GetRaftState(),
		Term:              statsUint64(s, "term"),
		LastLogIndex:      statsUint64(s, "last_log_index"),
		LastLogTerm:       statsUint64(s, "last_log_term"),
		CommitIndex:       statsUint64(s, "commit_index"),
		AppliedIndex:      statsUint64(s, "applied_index"),
		FSMPending:        statsUint64(s, "fsm_pending"),
		LastSnapshotIndex: statsUint64(s, "last_snapshot_index"),
		LastSnapshotTerm:  statsUint64(s, "last_snapshot_term"),
		NumPeers:          statsInt(s, "num_peers"),
		LastContact:       parseLastContact(s["last_contact"]),
	}
}

func statsUint64(m map[string]string, key string) uint64 {
	v, err := strconv.ParseUint(m[key], 10, 64)
	if err != nil {
		return 0
	}
	return v
}

func statsInt(m map[string]string, key string) int {
	v, err := strconv.Atoi(m[key])
	if err != nil {
		return 0
	}
	return v
}

// parseLastContact interprets the "last_contact" stat. The underlying value is
// "never" (no contact yet), "0" (this replica is the leader), or a duration
// string. They map to -1, 0, and the parsed duration respectively.
func parseLastContact(s string) time.Duration {
	switch s {
	case "never":
		return -1
	case "", "0":
		return 0
	default:
		d, err := time.ParseDuration(s)
		if err != nil {
			return -1
		}
		return d
	}
}

func (r *Raft) GetRaftState() RaftState {
	switch r.hraft.State() {
	case hraft.Follower:
		return Follower
	case hraft.Candidate:
		return Candidate
	case hraft.Leader:
		return Leader
	case hraft.Shutdown:
		return Shutdown
	default:
		panic(fmt.Errorf("unknown raft state: %v", r.hraft.State()))
	}
}

// GetRaftLeader returns the leader's replica ID as a string. It blocks if a leader is
// unknown currently and waits until a leader is known or context is canceled.
func (r *Raft) GetRaftLeader(ctx context.Context) (string, error) {
	_, id := r.hraft.LeaderWithID()
	if id != "" {
		return string(id), nil
	}

	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(100 * time.Millisecond):
			_, id := r.hraft.LeaderWithID()
			if id != "" {
				return string(id), nil
			}
		}
	}
}

// WaitForNewLeader blocks until a leader other than excludeId is elected or ctx is done.
// Use this when the previously known leader is unreachable and a new election is expected.
func (r *Raft) WaitForNewLeader(ctx context.Context, excludeId string) (string, error) {
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(100 * time.Millisecond):
			_, id := r.hraft.LeaderWithID()
			if id != "" && string(id) != excludeId {
				return string(id), nil
			}
		}
	}
}

// RaftServer identifies a voting member of a Raft group. It is a
// library-agnostic bootstrap descriptor: ReplicaId is the member's id and
// NodeId is the address the transport resolves to a network endpoint.
type RaftServer struct {
	ReplicaId string
	NodeId    string
}

func (r *Raft) Bootstrap(servers []RaftServer) error {
	hservers := make([]hraft.Server, len(servers))
	for i, s := range servers {
		hservers[i] = hraft.Server{
			Suffrage: hraft.Voter,
			ID:       hraft.ServerID(s.ReplicaId),
			Address:  hraft.ServerAddress(s.NodeId),
		}
	}

	cfg := hraft.Configuration{
		Servers: hservers,
	}
	f := r.hraft.BootstrapCluster(cfg)
	if err := f.Error(); err != nil && err != hraft.ErrCantBootstrap {
		return err
	}

	return nil
}

// AddVoter adds (or promotes to voter) a member of this Raft group. It must be
// called on the leader. prevIndex 0 means "apply against the latest
// configuration"; the change is committed through the Raft log, so it is durable
// and idempotent (adding an existing voter is a no-op).
func (r *Raft) AddVoter(replicaId string, nodeId string) error {
	f := r.hraft.AddVoter(hraft.ServerID(replicaId), hraft.ServerAddress(nodeId), 0, r.updateTimeout)
	return f.Error()
}

// RemoveServer removes a member from this Raft group. It must be called on the
// leader. Removing an absent member is a no-op.
func (r *Raft) RemoveServer(replicaId string) error {
	f := r.hraft.RemoveServer(hraft.ServerID(replicaId), 0, r.updateTimeout)
	return f.Error()
}

// GetConfiguration returns the current Raft group membership — the durable,
// actual set of members (independent of the cluster config). Used to reconcile
// membership against the desired config.
func (r *Raft) GetConfiguration() ([]RaftServer, error) {
	f := r.hraft.GetConfiguration()
	if err := f.Error(); err != nil {
		return nil, err
	}

	servers := f.Configuration().Servers
	result := make([]RaftServer, len(servers))
	for i, s := range servers {
		result[i] = RaftServer{
			ReplicaId: string(s.ID),
			NodeId:    string(s.Address),
		}
	}
	return result, nil
}

func (r *Raft) RaftMessage(request *transport.RaftMessageRequest) (*transport.RaftMessageResponse, error) {
	switch request.MessageType {
	case AppendEntriesRequest:
		msg := &raftpb.AppendEntriesRequest{}
		if err := msg.UnmarshalVT(request.Message); err != nil {
			return nil, err
		}
		resp, err := r.appendEntries(msg)
		if err != nil {
			return nil, err
		}
		data, err := resp.MarshalVT()
		if err != nil {
			return nil, err
		}
		return &transport.RaftMessageResponse{
			MessageType: AppendEntriesResponse,
			Message:     data,
		}, nil

	case RequestVoteRequest:
		msg := &raftpb.RequestVoteRequest{}
		if err := msg.UnmarshalVT(request.Message); err != nil {
			return nil, err
		}
		resp, err := r.requestVote(msg)
		if err != nil {
			return nil, err
		}
		data, err := resp.MarshalVT()
		if err != nil {
			return nil, err
		}
		return &transport.RaftMessageResponse{
			MessageType: RequestVoteResponse,
			Message:     data,
		}, nil

	case TimeoutNowRequest:
		msg := &raftpb.TimeoutNowRequest{}
		if err := msg.UnmarshalVT(request.Message); err != nil {
			return nil, err
		}
		resp, err := r.timeoutNow(msg)
		if err != nil {
			return nil, err
		}
		data, err := resp.MarshalVT()
		if err != nil {
			return nil, err
		}
		return &transport.RaftMessageResponse{
			MessageType: TimeoutNowResponse,
			Message:     data,
		}, nil

	case InstallSnapshotInitRequest:
		msg := &raftpb.InstallSnapshotInitRequest{}
		if err := msg.UnmarshalVT(request.Message); err != nil {
			return nil, err
		}
		return r.handleInstallSnapshotInitMessage(msg)

	case InstallSnapshotChunkRequest:
		msg := &raftpb.InstallSnapshotChunkRequest{}
		if err := msg.UnmarshalVT(request.Message); err != nil {
			return nil, err
		}
		return r.handleInstallSnapshotChunkMessage(msg)

	default:
		return nil, fmt.Errorf("unknown message type: %v", request.MessageType)
	}
}

// handleInstallSnapshotInitMessage starts a new snapshot session. hraft's
// InstallSnapshot handler runs on the main Raft goroutine and io.Copies the pipe
// until EOF, so the goroutine is blocked for the whole transfer.
func (r *Raft) handleInstallSnapshotInitMessage(msg *raftpb.InstallSnapshotInitRequest) (*transport.RaftMessageResponse, error) {
	// A new Init means a (possibly new) leader is starting over. Release any
	// session still in flight so the main Raft goroutine blocked on its pipe is
	// unwedged before we start another one.
	r.snapshotSessionMu.Lock()
	prev := r.snapshotSession
	r.snapshotSessionMu.Unlock()
	if prev != nil {
		r.abandonSnapshotSession(prev, errSnapshotSessionSuperseded)
	}

	pr, pw := io.Pipe()

	r.snapshotSessionMu.Lock()
	r.snapshotSessionSeq++
	session := &snapshotSession{
		id:           r.snapshotSessionSeq,
		pipeWriter:   pw,
		expectedSize: msg.Size,
		resultCh:     make(chan snapshotSessionResult, 1),
		startTime:    time.Now(),
	}
	r.snapshotSession = session
	r.snapshotSessionMu.Unlock()

	hreq := decodeInstallSnapshotInitRequest(msg)
	go func() {
		resp, err := r.installSnapshot(hreq, pr)
		session.resultCh <- snapshotSessionResult{resp: resp, err: err}
	}()

	if msg.Size == 0 {
		// Empty snapshot: no chunks follow, so complete immediately.
		r.snapshotSessionMu.Lock()
		session.closed = true
		if r.snapshotSession == session {
			r.snapshotSession = nil
		}
		r.snapshotSessionMu.Unlock()
		pw.Close()
		return r.finishSnapshotSession(session, 0)
	}

	// Arm the inactivity deadline. No chunk handler can run until the sender sees
	// the Init response returned below, so touching the session here is race-free.
	r.snapshotSessionMu.Lock()
	session.deadline = time.Now().Add(r.snapshotSessionTimeout)
	session.timer = time.AfterFunc(r.snapshotSessionTimeout, func() { r.snapshotDeadlineFired(session) })
	r.snapshotSessionMu.Unlock()

	respData, err := (&raftpb.InstallSnapshotInitResponse{SessionId: session.id}).MarshalVT()
	if err != nil {
		r.abandonSnapshotSession(session, err)
		return nil, err
	}
	return &transport.RaftMessageResponse{MessageType: InstallSnapshotInitResponse, Message: respData}, nil
}

// handleInstallSnapshotChunkMessage writes one chunk to the active session's
// pipe. Chunks stamped with a stale session id (from a superseded stream) are
// rejected rather than corrupting the current transfer.
func (r *Raft) handleInstallSnapshotChunkMessage(msg *raftpb.InstallSnapshotChunkRequest) (*transport.RaftMessageResponse, error) {
	r.snapshotSessionMu.Lock()
	session := r.snapshotSession
	if session == nil || session.closed || session.id != msg.SessionId {
		r.snapshotSessionMu.Unlock()
		return nil, fmt.Errorf("no active snapshot session for id %d", msg.SessionId)
	}
	pw := session.pipeWriter
	r.snapshotSessionMu.Unlock()

	// Write outside the lock: it blocks until the main goroutine's io.Copy drains
	// it, and abandonSnapshotSession needs the lock to release us via CloseWithError.
	if _, err := pw.Write(msg.Data); err != nil {
		// The pipe was closed (session abandoned, superseded, or the reader
		// errored). Ensure teardown ran and report the failure.
		r.abandonSnapshotSession(session, err)
		return nil, err
	}

	r.snapshotSessionMu.Lock()
	if r.snapshotSession != session || session.closed {
		// Abandoned/superseded while we were writing.
		r.snapshotSessionMu.Unlock()
		return nil, fmt.Errorf("install snapshot session %d is no longer active", msg.SessionId)
	}
	session.bytesReceived += int64(len(msg.Data))
	session.deadline = time.Now().Add(r.snapshotSessionTimeout) // progress: extend deadline
	bytesReceived := session.bytesReceived
	complete := session.bytesReceived >= session.expectedSize
	if complete {
		session.closed = true
		if session.timer != nil {
			session.timer.Stop()
		}
		r.snapshotSession = nil
	}
	r.snapshotSessionMu.Unlock()

	if !complete {
		return &transport.RaftMessageResponse{MessageType: InstallSnapshotChunkResponse}, nil
	}

	pw.Close() // EOF: the main goroutine finishes io.Copy and applies the snapshot.
	return r.finishSnapshotSession(session, bytesReceived)
}

// finishSnapshotSession waits for the install goroutine's result and builds the
// final chunk response. The session must already be marked closed and cleared.
func (r *Raft) finishSnapshotSession(session *snapshotSession, bytesReceived int64) (*transport.RaftMessageResponse, error) {
	result := <-session.resultCh
	RecordSnapshot(r.nodeId, r.applicationName, r.shardId, r.replicaId, "install", time.Since(session.startTime), bytesReceived, result.err)
	if result.err != nil {
		return nil, result.err
	}
	data, err := encodeInstallSnapshotChunkResponse(result.resp).MarshalVT()
	if err != nil {
		return nil, err
	}
	return &transport.RaftMessageResponse{
		MessageType: InstallSnapshotChunkResponse,
		Message:     data,
	}, nil
}

// abandonSnapshotSession tears down a session that will never complete (sender
// vanished, superseded by a new Init, or a write error). It closes the pipe with
// an error, which unblocks the main Raft goroutine's io.Copy so the node can
// resume normal Raft processing. Idempotent and safe to call from any goroutine.
func (r *Raft) abandonSnapshotSession(session *snapshotSession, cause error) {
	r.snapshotSessionMu.Lock()
	if session.closed {
		r.snapshotSessionMu.Unlock()
		return
	}
	session.closed = true
	if session.timer != nil {
		session.timer.Stop()
	}
	if r.snapshotSession == session {
		r.snapshotSession = nil
	}
	bytesReceived := session.bytesReceived
	r.snapshotSessionMu.Unlock()

	// Unblock hraft's io.Copy on the main goroutine; its InstallSnapshot RPC then
	// returns an error and the install goroutine drains into the buffered resultCh.
	session.pipeWriter.CloseWithError(cause)
	RecordSnapshot(r.nodeId, r.applicationName, r.shardId, r.replicaId, "install", time.Since(session.startTime), bytesReceived, cause)
}

// snapshotDeadlineFired is the inactivity-deadline callback. If a chunk pushed
// the deadline forward after this timer was scheduled it reschedules; otherwise
// the sender has gone quiet and the session is abandoned.
func (r *Raft) snapshotDeadlineFired(session *snapshotSession) {
	r.snapshotSessionMu.Lock()
	if session.closed {
		r.snapshotSessionMu.Unlock()
		return
	}
	if remaining := time.Until(session.deadline); remaining > 0 {
		session.timer.Reset(remaining)
		r.snapshotSessionMu.Unlock()
		return
	}
	r.snapshotSessionMu.Unlock()

	r.abandonSnapshotSession(session, errSnapshotSessionTimeout)
}

func (r *Raft) appendEntries(request *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	ch := make(chan hraft.RPCResponse, 1)
	// A leader's commit index is a fact whether or not this replica can accept the
	// entries that came with it, so it is recorded before they are handed over.
	r.leaderCommit.note(request.LeaderCommitIndex)

	rpc := hraft.RPC{
		Command:  decodeAppendEntriesRequest(request),
		RespChan: ch,
	}

	// Heartbeat detection: use the fast path to avoid head-of-line blocking.
	if request.Term != 0 && request.PrevLogEntry == 0 && request.PrevLogTerm == 0 &&
		len(request.Entries) == 0 && request.LeaderCommitIndex == 0 {
		r.transport.Heartbeat(rpc)
	} else {
		r.transport.Producer() <- rpc
	}

	resp := <-ch
	if resp.Error != nil {
		return nil, resp.Error
	}
	return encodeAppendEntriesResponse(resp.Response.(*hraft.AppendEntriesResponse)), nil
}

func (r *Raft) requestVote(request *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	ch := make(chan hraft.RPCResponse, 1)
	rpc := hraft.RPC{
		Command:  decodeRequestVoteRequest(request),
		RespChan: ch,
	}

	r.transport.Producer() <- rpc

	resp := <-ch
	if resp.Error != nil {
		return nil, resp.Error
	}
	return encodeRequestVoteResponse(resp.Response.(*hraft.RequestVoteResponse)), nil
}

func (r *Raft) timeoutNow(request *raftpb.TimeoutNowRequest) (*raftpb.TimeoutNowResponse, error) {
	ch := make(chan hraft.RPCResponse, 1)
	rpc := hraft.RPC{
		Command:  decodeTimeoutNowRequest(request),
		RespChan: ch,
	}

	r.transport.Producer() <- rpc

	resp := <-ch
	if resp.Error != nil {
		return nil, resp.Error
	}
	return encodeTimeoutNowResponse(resp.Response.(*hraft.TimeoutNowResponse)), nil
}

func (r *Raft) installSnapshot(request *hraft.InstallSnapshotRequest, data io.Reader) (*hraft.InstallSnapshotResponse, error) {
	ch := make(chan hraft.RPCResponse, 1)
	rpc := hraft.RPC{
		Command:  request,
		RespChan: ch,
		Reader:   data,
	}

	r.transport.Producer() <- rpc

	resp := <-ch
	if resp.Error != nil {
		return nil, resp.Error
	}
	return resp.Response.(*hraft.InstallSnapshotResponse), nil
}

// newFileSnapshotStore opens (creating if needed) the per-replica snapshot
// store. It lives under a single top-level snapshots/ dir:
// <baseDir>/snapshots/<replicaId>. (hraft.NewFileSnapshotStore manages its own
// "snapshots" subdir beneath the path it is given.) The layout is shared by
// live replicas (NewRaft) and dormant seeded ones (NewSeeder), so a seeded
// replica is promoted in place by simply constructing a Raft over it.
func newFileSnapshotStore(baseDir string, replicaId string) *hraft.FileSnapshotStore {
	snapshotDir := filepath.Join(baseDir, "snapshots", replicaId)
	if err := os.MkdirAll(snapshotDir, os.ModePerm); err != nil {
		panic(err)
	}

	hfss, err := hraft.NewFileSnapshotStore(snapshotDir, 3, os.Stderr)
	if err != nil {
		panic(fmt.Errorf("raft.NewFileSnapshotStore(%q, ...): %v", snapshotDir, err))
	}
	return hfss
}

// newConfig returns the hashicorp/raft configuration of a replica.
func newConfig(replicaId string, restoreSnapshotOnStart bool, timeouts Timeouts) *hraft.Config {
	cfg := hraft.DefaultConfig()
	cfg.LocalID = hraft.ServerID(replicaId)
	cfg.Logger = hclog.New(&hclog.LoggerOptions{
		Name:       replicaId,
		Level:      hclog.LevelFromString("error"),
		Output:     os.Stdout,
		JSONFormat: true,
	}) // TODO: pass logger
	cfg.NoSnapshotRestoreOnStart = !restoreSnapshotOnStart
	cfg.NoLegacyTelemetry = true
	timeouts.WithDefaults().apply(cfg)
	return cfg
}

// NewRaft creates a Raft replica. nodeId is the id of the node hosting this
// replica; it doubles as the Raft transport address (peers are addressed by
// node id, see AddVoter) and labels this replica's metrics. raftStore is the
// replica's durable log and stable state, as handed out by Stores.ForReplica.
// Zero fields of timeouts mean their defaults; Timeouts.Validate reports values
// hashicorp/raft rejects (NewRaft panics on them).
func NewRaft(baseDir string, nodeId string, applicationName string, shardId string, replicaId string, core AppCore, trans transport.DataPlane, raftStore ReplicaStore, restoreSnapshotOnStart bool, updateTimeout time.Duration, snapshotSessionTimeout time.Duration, timeouts Timeouts) *Raft {
	if snapshotSessionTimeout <= 0 {
		snapshotSessionTimeout = defaultSnapshotSessionTimeout
	}

	cfg := newConfig(replicaId, restoreSnapshotOnStart, timeouts)

	hfss := newFileSnapshotStore(baseDir, replicaId)

	transport := NewRaftTransport(nodeId, trans)

	fsm := NewFSMAdapter(core)

	// Time the cold start: hraft.NewRaft opens the stores, restores the latest
	// snapshot into the FSM and scans the log before returning.
	startupStart := time.Now()
	r, err := hraft.NewRaft(cfg, fsm, raftStore.Log, raftStore.Stable, hfss, transport)
	if err != nil {
		panic(err)
	}
	RecordReplicaStartup(nodeId, applicationName, shardId, replicaId, time.Since(startupStart))

	return &Raft{
		hraft:                  r,
		fsm:                    fsm,
		store:                  raftStore,
		hfss:                   hfss,
		transport:              transport,
		nodeId:                 nodeId,
		applicationName:        applicationName,
		shardId:                shardId,
		replicaId:              replicaId,
		updateTimeout:          updateTimeout,
		snapshotSessionTimeout: snapshotSessionTimeout,
	}
}
