package commands

import (
	"log"
	"math/rand/v2"

	"github.com/spf13/cobra"

	"github.com/evrblk/monstera/cluster"
)

var configCmd = &cobra.Command{
	Use:   "config",
	Short: "Working with cluster configs",
}

var initCmdCfg struct {
	outputConfigPath string
	nodeAddresses    []string
	nodeIds          []string
	nodeZones        []string
}

var initCmd = &cobra.Command{
	Use:   "init",
	Short: "Creates a new cluster config",
	Run: func(cmd *cobra.Command, args []string) {
		if len(initCmdCfg.nodeAddresses) != len(initCmdCfg.nodeIds) {
			log.Fatal("node-address and node-id must have the same length")
		}

		// Zones are all-or-nothing: a partially labeled cluster is almost
		// always a forgotten flag, and --node-zone is positional like the rest.
		if len(initCmdCfg.nodeZones) != 0 && len(initCmdCfg.nodeZones) != len(initCmdCfg.nodeIds) {
			log.Fatal("node-zone must be given for every node or for none: it must have the same length as node-id")
		}

		config := cluster.CreateEmptyConfig()

		for i := range initCmdCfg.nodeAddresses {
			_, err := config.CreateNode(initCmdCfg.nodeIds[i], initCmdCfg.nodeAddresses[i])
			if err != nil {
				log.Fatal(err)
			}
			if len(initCmdCfg.nodeZones) != 0 {
				if err := config.SetNodeZone(initCmdCfg.nodeIds[i], initCmdCfg.nodeZones[i]); err != nil {
					log.Fatal(err)
				}
			}
		}

		err := config.Validate()
		if err != nil {
			log.Fatal(err)
		}

		err = cluster.WriteConfigToFile(config, initCmdCfg.outputConfigPath)
		if err != nil {
			log.Fatal(err)
		}
	},
}

var addNodeCmdCfg struct {
	inputConfigPath  string
	outputConfigPath string
	nodeAddress      string
	nodeId           string
	zone             string
}

var addNodeCmd = &cobra.Command{
	Use:   "add-node",
	Short: "Adds node to the cluster config",
	Run: func(cmd *cobra.Command, args []string) {
		config, err := cluster.LoadConfigFromFile(addNodeCmdCfg.inputConfigPath)
		if err != nil {
			log.Fatal(err)
		}

		_, err = config.CreateNode(addNodeCmdCfg.nodeId, addNodeCmdCfg.nodeAddress)
		if err != nil {
			log.Fatal(err)
		}
		if addNodeCmdCfg.zone != "" {
			if err := config.SetNodeZone(addNodeCmdCfg.nodeId, addNodeCmdCfg.zone); err != nil {
				log.Fatal(err)
			}
		}

		config.IncrementVersion()

		err = config.Validate()
		if err != nil {
			log.Fatal(err)
		}

		output := addNodeCmdCfg.outputConfigPath
		if output == "" {
			output = addNodeCmdCfg.inputConfigPath
		}
		err = cluster.WriteConfigToFile(config, output)
		if err != nil {
			log.Fatal(err)
		}
	},
}

var addApplicationCmdCfg struct {
	inputConfigPath   string
	outputConfigPath  string
	applicationName   string
	implementation    string
	replicationFactor int
	shardsCount       int
}

var addApplicationCmd = &cobra.Command{
	Use:   "add-application",
	Short: "Adds application to the cluster config",
	Run: func(cmd *cobra.Command, args []string) {
		// Shards must evenly partition the 4-byte keyspace, so the count has
		// to be a power of 2; anything else would only fail much later in
		// Validate() with an error that doesn't mention the flag.
		shardsCount := addApplicationCmdCfg.shardsCount
		if shardsCount < 1 || shardsCount&(shardsCount-1) != 0 {
			log.Fatalf("--shards-count must be a power of 2, got %d", shardsCount)
		}

		config, err := cluster.LoadConfigFromFile(addApplicationCmdCfg.inputConfigPath)
		if err != nil {
			log.Fatal(err)
		}

		if addApplicationCmdCfg.replicationFactor < 1 || addApplicationCmdCfg.replicationFactor > len(config.Nodes) {
			log.Fatalf("--replication-factor must be between 1 and the number of nodes in the config (%d), got %d", len(config.Nodes), addApplicationCmdCfg.replicationFactor)
		}

		_, err = config.CreateApplication(addApplicationCmdCfg.applicationName, addApplicationCmdCfg.implementation, int32(addApplicationCmdCfg.replicationFactor))
		if err != nil {
			log.Fatal(err)
		}

		nodes := make([]string, len(config.Nodes))
		for i := range config.Nodes {
			nodes[i] = config.Nodes[i].Id
		}

		shardSize := int64(cluster.KeyspacePerApplication) / int64(addApplicationCmdCfg.shardsCount)
		for i := 0; i < addApplicationCmdCfg.shardsCount; i++ {
			lowerBound := cluster.ShardKey(int64(i) * shardSize)
			upperBound := cluster.ShardKey(int64(i+1)*shardSize - 1)

			shard, err := config.CreateShard(addApplicationCmdCfg.applicationName, lowerBound, upperBound, "")
			if err != nil {
				log.Fatal(err)
			}

			shuffledNodes := make([]string, len(nodes))
			copy(shuffledNodes, nodes)
			rand.Shuffle(len(shuffledNodes), func(i, j int) {
				shuffledNodes[i], shuffledNodes[j] = shuffledNodes[j], shuffledNodes[i]
			})

			for j := 0; j < addApplicationCmdCfg.replicationFactor; j++ {
				_, err := config.CreateReplica(addApplicationCmdCfg.applicationName, shard.Id, shuffledNodes[j])
				if err != nil {
					log.Fatal(err)
				}
			}
		}

		config.IncrementVersion()

		err = config.Validate()
		if err != nil {
			log.Fatal(err)
		}

		output := addApplicationCmdCfg.outputConfigPath
		if output == "" {
			output = addApplicationCmdCfg.inputConfigPath
		}
		err = cluster.WriteConfigToFile(config, output)
		if err != nil {
			log.Fatal(err)
		}
	},
}

func init() {
	rootCmd.AddCommand(configCmd)

	// config init
	configCmd.AddCommand(initCmd)
	initCmd.PersistentFlags().StringVarP(&initCmdCfg.outputConfigPath, "output", "", "", "Monstera cluster config output path")
	panicIfNotNil(initCmd.MarkPersistentFlagRequired("output"))
	initCmd.PersistentFlags().StringArrayVarP(&initCmdCfg.nodeAddresses, "node-address", "", nil, "Cluster node addresses (host:port), minimum 3")
	panicIfNotNil(initCmd.MarkPersistentFlagRequired("node-address"))
	initCmd.PersistentFlags().StringArrayVarP(&initCmdCfg.nodeIds, "node-id", "", nil, "Cluster node IDs, minimum 3")
	panicIfNotNil(initCmd.MarkPersistentFlagRequired("node-id"))
	initCmd.PersistentFlags().StringArrayVarP(&initCmdCfg.nodeZones, "node-zone", "", nil, "Cluster node zones (e.g. availability zones), in the same order as --node-id; all nodes or none (optional)")

	// config add-node
	configCmd.AddCommand(addNodeCmd)
	addNodeCmd.PersistentFlags().StringVarP(&addNodeCmdCfg.outputConfigPath, "output", "", "", "Monstera cluster config output path")
	addNodeCmd.PersistentFlags().StringVarP(&addNodeCmdCfg.inputConfigPath, "config", "", "", "Monstera cluster config input path")
	panicIfNotNil(addNodeCmd.MarkPersistentFlagRequired("config"))
	addNodeCmd.PersistentFlags().StringVarP(&addNodeCmdCfg.nodeAddress, "node-address", "", "", "Cluster node address (host:port)")
	panicIfNotNil(addNodeCmd.MarkPersistentFlagRequired("node-address"))
	addNodeCmd.PersistentFlags().StringVarP(&addNodeCmdCfg.nodeId, "node-id", "", "", "Cluster node ID")
	panicIfNotNil(addNodeCmd.MarkPersistentFlagRequired("node-id"))
	addNodeCmd.PersistentFlags().StringVarP(&addNodeCmdCfg.zone, "zone", "", "", "Zone (e.g. availability zone) of the node, used by zone-aware clients (optional)")

	// config add-application
	configCmd.AddCommand(addApplicationCmd)
	addApplicationCmd.PersistentFlags().StringVarP(&addApplicationCmdCfg.outputConfigPath, "output", "", "", "Monstera cluster config output path")
	addApplicationCmd.PersistentFlags().StringVarP(&addApplicationCmdCfg.inputConfigPath, "config", "", "", "Monstera cluster config input path")
	panicIfNotNil(addApplicationCmd.MarkPersistentFlagRequired("config"))
	addApplicationCmd.PersistentFlags().StringVarP(&addApplicationCmdCfg.applicationName, "name", "", "", "Application name")
	panicIfNotNil(addApplicationCmd.MarkPersistentFlagRequired("name"))
	addApplicationCmd.PersistentFlags().StringVarP(&addApplicationCmdCfg.implementation, "implementation", "", "", "Application implementation")
	panicIfNotNil(addApplicationCmd.MarkPersistentFlagRequired("implementation"))
	addApplicationCmd.PersistentFlags().IntVarP(&addApplicationCmdCfg.replicationFactor, "replication-factor", "", 3, "Replication factor")
	addApplicationCmd.PersistentFlags().IntVarP(&addApplicationCmdCfg.shardsCount, "shards-count", "", 16, "Shards count (power of 2)")
}

func panicIfNotNil(err error) {
	if err != nil {
		panic(err)
	}
}
