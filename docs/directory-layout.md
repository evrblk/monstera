# Directory Layout

A node's `data_dir` is organized in the following way:

```
<data_dir>/
├── config/
│   ├── cluster.json       # applied cluster config
│   └── node.json          # node identity
├── raft/                  # raft log + stable store (Badger): one shared store, or <replicaId>/ per replica
├── snapshots/
│   └── <replicaId>/       # per-replica raft snapshot store
└── cores/                 # application core store(s)
```

`config/node.json` holds the node ID. A brand new node starts with an empty `config` directory which means the node
has not been provisioned yet. The first call of `Bootstrap` assigns a node ID and a cluster config. After that the
node becomes ready. The current cluster config lives in `config/cluster.json`. It is rewritten atomically on every
`UpdateClusterConfig`. This makes the data directory self-describing and the applied config durable across restarts.

`raft/` holds the Raft log and stable stores of all replicas on the node, in BadgerDB. By default it is a single
BadgerDB instance shared by all replicas. Each replica has a unique prefix which allows all of them to share a single
KV store without collisions.

With `NodeConfig.UsePerReplicaRaftStores` set to `true` every replica gets its own BadgerDB instance instead, in
`raft/<replicaId>/`:

```
raft/
├── <replicaId>/           # Badger store of one replica
└── <replicaId>/
```

A single shared instance keeps memory use, open file handles and background work low. Separate instances keep replicas
from sharing compaction and value log GC, and removing a replica deletes its directory, at the cost of a full BadgerDB
instance (memtables, block cache, background goroutines) per replica. A per-replica store is opened when its replica is
created on the node and removed together with the replica.

The two layouts are not interchangeable. A node refuses to start if `raft/` holds the other layout, because its replicas
would come up with empty Raft logs. Changing the layout of an existing node requires wiping its replicas and letting
them catch up again from other replicas.

`snapshots/<replicaId>/` stores a few latest (3 by default, configurable) Raft snapshots They are available via
`ListReplicaSnapshots` API.

`cores/` stores all data for application cores. This is only a convention and not enforced by the framework.
