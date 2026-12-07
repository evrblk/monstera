# Directory Layout

A node's `data_dir` is organized in the following way:

```
<data_dir>/
├── config/
│   ├── cluster.json       # applied cluster config
│   └── node.json          # node identity
├── raft/                  # raft log + stable store: one shared Badger store, or <replicaId>/ per replica
├── snapshots/
│   └── <replicaId>/       # per-replica raft snapshot store
└── cores/                 # application core store(s)
```

`config/node.json` holds the node ID. A brand new node starts with an empty `config` directory which means the node
has not been provisioned yet. The first call of `Bootstrap` assigns a node ID and a cluster config. After that the
node becomes ready. The current cluster config lives in `config/cluster.json`. It is rewritten atomically on every
`UpdateClusterConfig`. This makes the data directory self-describing and the applied config durable across restarts.

`raft/` holds the Raft log and stable stores of all replicas on the node. How it is laid out is chosen by
`NodeConfig.RaftStore` (see [Raft store and timers](raft-tuning.md) for the trade-offs):

| `RaftStore` | Layout of `raft/` |
|---|---|
| `RaftStoreBadgerPerNode` (default) | One BadgerDB instance shared by all replicas. Each replica has a unique key prefix, which lets all of them share a single KV store without collisions. |
| `RaftStoreBadgerPerReplica` | One BadgerDB instance per replica, in `raft/<replicaId>/`. |
| `RaftStoreRaftWal` | One [hashicorp/raft-wal](https://github.com/hashicorp/raft-wal) write-ahead log per replica, in `raft/<replicaId>/`: segment files (`*.wal`) for the log, and `wal-meta.db` for the stable store. |
| `RaftStoreInMemory` | Nothing: one in-memory BadgerDB shared by all replicas, lost when the node stops. For tests and debugging only. |

```
raft/                      # RaftStoreBadgerPerReplica or RaftStoreRaftWal
├── <replicaId>/           # store of one replica
└── <replicaId>/
```

A per-replica store is opened when its replica is created on the node, and removed together with the replica (removing
a replica deletes its directory).

The layouts are not interchangeable. A node refuses to start if `raft/` holds the state of a store type other than the
configured one, because its replicas would come up with empty Raft logs. Changing the store type of an existing node
requires wiping its replicas and letting them catch up again from other replicas.

`snapshots/<replicaId>/` stores a few latest (3 by default, configurable) Raft snapshots They are available via
`ListReplicaSnapshots` API.

`cores/` stores all data for application cores. This is only a convention and not enforced by the framework.
