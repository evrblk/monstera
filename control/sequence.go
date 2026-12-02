// Package control drives deterministic, resumable cluster reconfiguration
// sequences (add node, move shard, ...) over the transport admin plane. A planner
// turns a base cluster.Config into a Sequence — an ordered list of small,
// individually-safe config mutations with all generated ids frozen in. The
// executor replays the sequence step by step: push each step's config to every
// node, wait for full convergence and any gates, checkpoint, advance. The sequence
// never embeds configs; each step's target config is re-derived by folding
// mutations onto the pinned base config, so execution is deterministic and resume
// is just "reload base + sequence, re-fold up to the cursor, continue".
package control

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/evrblk/monstera/internal/fsutil"
)

// Sequence kinds.
const (
	KindAddNode     = "add_node"
	KindSetNodeZone = "set_node_zone"
	KindMoveShard   = "move_shard"
	KindSplitShard  = "split_shard"
)

// Step kinds.
const (
	StepApplyConfig = "apply_config"
	StepBake        = "bake"         // wait/soak between config steps; no config change
	StepSendCommand = "send_command" // deliver a ControlCommand through a shard's Raft log (split cutoff)
)

// Mutation kinds.
const (
	MutationAddNode       = "add_node"
	MutationSetNodeZone   = "set_node_zone" // set (or replace) a node's zone label
	MutationAddReplica    = "add_replica"
	MutationRemoveReplica = "remove_replica"
	MutationSplitShard    = "split_shard"    // parent -> splitting + create activating children
	MutationCompleteSplit = "complete_split" // parent -> inactive, children -> active
)

// Control command kinds (send_command steps).
const (
	CommandSplitCutoff = "split_cutoff"
)

// Gate kinds.
const (
	GateConfigConverged = "config_converged"
	GateReplicaCaughtUp = "replica_caught_up"
	GateLeaderElected   = "leader_elected"
	GateChildrenSeeded  = "children_seeded" // every child of a splitting shard is seeded within MaxLagEntries
)

// Action kinds.
const (
	ActionLeadershipTransfer = "leadership_transfer"
)

// Sequence and Step statuses.
const (
	StatusPending   = "pending"
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	StatusDone      = "done"
)

// Sequence is a compact, persisted operation log: the base config's identity
// (version + hash) plus the ordered mutation steps, a cursor (the next step to
// run == resume point), and status. It is the single source of truth for resume.
type Sequence struct {
	Name        string  `json:"name"`
	Kind        string  `json:"kind"`         // add_node | set_node_zone | move_shard | split_shard
	BaseVersion int64   `json:"base_version"` // version of the base config this plan derives from
	BaseHash    string  `json:"base_hash"`    // hash of the base config (identity/integrity check)
	CreatedAt   string  `json:"created_at"`   // RFC3339; stamped by the caller at persist time
	Steps       []*Step `json:"steps"`
	Cursor      int     `json:"cursor"` // next step to run == resume point
	Status      string  `json:"status"` // pending | running | completed | failed
}

// Step is one config transition (apply_config) or, for the future split cutoff, a
// control command (send_command). Its target config is BaseVersion+Index+1 and is
// re-derived by folding Mutations onto the running config.
type Step struct {
	Index       int             `json:"index"`
	Description string          `json:"description"`
	Kind        string          `json:"kind"`                  // apply_config | send_command
	Version     int64           `json:"version"`               // resulting config version (== BaseVersion + Index + 1)
	Mutations   []Mutation      `json:"mutations,omitempty"`   // config delta folded onto the running config
	PreActions  []Action        `json:"pre_actions,omitempty"` // e.g. leadership_transfer before a removal
	Gates       []Gate          `json:"gates,omitempty"`       // completion conditions
	WaitFor     string          `json:"wait_for,omitempty"`    // for bake steps: soak duration (Go duration string)
	Command     *ControlCommand `json:"command,omitempty"`     // for send_command (split cutoff; placeholder)
	Status      string          `json:"status"`                // pending | running | done
	StartedAt   string          `json:"started_at,omitempty"`
	CompletedAt string          `json:"completed_at,omitempty"`
}

// Mutation is a deterministic, self-contained edit to a cluster.Config. All
// generated ids (e.g. a new replica id) are frozen here at plan time so folding
// reproduces byte-identical configs on every run.
type Mutation struct {
	Kind            string `json:"kind"`                       // add_node | set_node_zone | add_replica | remove_replica | split_shard | complete_split
	NodeId          string `json:"node_id,omitempty"`          // add_node, set_node_zone
	GrpcAddress     string `json:"grpc_address,omitempty"`     // add_node
	Zone            string `json:"zone,omitempty"`             // add_node (optional), set_node_zone
	ApplicationName string `json:"application_name,omitempty"` // replica ops, split_shard
	ShardId         string `json:"shard_id,omitempty"`         // replica ops, split_shard/complete_split (the parent)
	ReplicaId       string `json:"replica_id,omitempty"`       // replica ops (frozen at plan time)
	ReplicaNodeId   string `json:"replica_node_id,omitempty"`  // add_replica target node

	// SplitChildren fully specifies the activating children a split_shard
	// mutation creates: ids, bounds and replica placements are all frozen at
	// plan time (co-located with the parent's replicas).
	SplitChildren []SplitChildSpec `json:"split_children,omitempty"`
}

// SplitChildSpec is one child shard created by a split_shard mutation.
type SplitChildSpec struct {
	ShardId    string              `json:"shard_id"`
	LowerBound string              `json:"lower_bound"` // hex, 4 bytes
	UpperBound string              `json:"upper_bound"` // hex, 4 bytes
	Replicas   []SplitChildReplica `json:"replicas"`
}

// SplitChildReplica is one replica placement of a split child.
type SplitChildReplica struct {
	ReplicaId string `json:"replica_id"`
	NodeId    string `json:"node_id"`
}

// Gate is a completion condition for a step, polled over the transport.
type Gate struct {
	Kind          string `json:"kind"` // config_converged | replica_caught_up | leader_elected
	ShardId       string `json:"shard_id,omitempty"`
	ReplicaId     string `json:"replica_id,omitempty"`
	MaxLagEntries uint64 `json:"max_lag_entries,omitempty"`
}

// Action is a side effect run before a step's push (a pre-action).
type Action struct {
	Kind      string `json:"kind"` // leadership_transfer
	ShardId   string `json:"shard_id,omitempty"`
	ReplicaId string `json:"replica_id,omitempty"` // replica to move leadership away from
}

// ControlCommand is a command delivered through a shard's Raft log (the split
// cutoff): the one kind of change that must reach every replica at the same
// log position and therefore cannot ride on a config push.
type ControlCommand struct {
	Kind    string `json:"kind"` // split_cutoff
	ShardId string `json:"shard_id,omitempty"`
}

// LoadSequence reads a sequence from a JSON file.
func LoadSequence(path string) (*Sequence, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var seq Sequence
	if err := json.Unmarshal(data, &seq); err != nil {
		return nil, fmt.Errorf("parsing sequence %s: %w", path, err)
	}
	return &seq, nil
}

// SaveSequence writes a sequence checkpoint to a JSON file atomically and
// durably (see fsutil.WriteFileAtomic): a crash or power loss mid-write never
// leaves a torn, zero-length, or partially-written checkpoint for the CLI resume
// path to choke on.
func SaveSequence(path string, seq *Sequence) error {
	data, err := json.MarshalIndent(seq, "", "  ")
	if err != nil {
		return err
	}
	return fsutil.WriteFileAtomic(path, data, 0644)
}
