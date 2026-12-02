package codegen

import (
	"fmt"

	. "github.com/dave/jennifer/jen" //lint:ignore ST1001 jen helpers are so much nicer to use with dot-importing
)

// GenerateWorkers generates, for each core, the typed environment shard workers
// of that core are built from: the shard, the replica, a reader over the core's
// local state, an updater bound to the shard, and a logger. It also generates the
// option that registers a worker on the core's adapter, with its placement (the
// shard's leader, or every replica), and the adapter's side of
// monstera.ShardWorkerSource.
func GenerateWorkers(cfg *MonsteraYaml) (string, error) {
	f := NewFilePath(cfg.GoCode.OutputPackage)
	f.HeaderComment(generatedCodeComment)
	f.ImportAlias(mrpcPkg, "mrpc")

	for _, core := range cfg.Cores {
		generateWorkerSupport(f, core, cfg)
	}

	return fmt.Sprintf("%#v", f), nil
}

func generateWorkerSupport(f *File, core *MonsteraCore, cfg *MonsteraYaml) {
	corepb := cfg.GoCode.CoreTypesPackage
	adapterName := core.Name + "CoreAdapter"
	coreVarName := firstCharToLower(core.Name) + "Core"
	envName := core.Name + "WorkerEnv"
	readerApi := core.Name + "ReaderApi"
	updaterApi := core.Name + "UpdaterApi"
	factoryName := core.Name + "WorkerFactory"
	registrationName := core.Name + "WorkerRegistration"
	optionName := core.Name + "AdapterOption"
	readerImpl := firstCharToLower(core.Name) + "Reader"
	updaterImpl := firstCharToLower(core.Name) + "Updater"

	// type <Core>WorkerEnv
	f.Comment(envName + " is everything a shard worker of " + core.Name + " gets: the shard it runs for,")
	f.Comment("the replica it runs on, typed access to that replica's local state, and typed")
	f.Comment("proposals through the shard's own Raft group. It has no client on purpose: it")
	f.Comment("cannot reach another shard.")
	f.Comment("A worker that needs more (another Monstera client, an HTTP client) captures it")
	f.Comment("in the factory function it registers.")
	f.Comment("A worker that runs on the shard's leader (the default) may propose updates. A worker")
	f.Comment("registered with monstera.OnEveryReplica only observes its replica, where the local")
	f.Comment("state trails the leader like any follower read, and every call of its Updater fails")
	f.Comment("with monstera.ErrWorkerReadOnly.")
	f.Type().Id(envName).Struct(
		Id("Shard").Op("*").Qual(clusterPkg, "Shard").Comment("copy: id and key bounds"),
		Id("ReplicaId").String().Comment("the replica this instance runs on"),
		Id("Reader").Id(readerApi).Comment("direct, in-process reads of this replica's state"),
		Id("Updater").Id(updaterApi).Comment("updates proposed through this shard's Raft group"),
		Id("Logger").Op("*").Qual("log/slog", "Logger"),
	)
	f.Line()

	// type <Core>ReaderApi
	f.Comment(readerApi + " reads the local state of the replica a worker runs on. Reads are")
	f.Comment("served by this replica's core in-process, without marshaling, and are hints: carry")
	f.Comment("the conditions a decision relied on into the update that acts on them. A response")
	f.Comment("is the core's own object, not a copy: treat it as read-only.")
	f.Type().Id(readerApi).InterfaceFunc(func(g *Group) {
		for _, read := range core.ReadMethods {
			g.Id(read.Name).Params(
				Id("ctx").Qual("context", "Context"),
				Id("req").Op("*").Qual(corepb, read.Name+"Request"),
			).Params(
				List(Op("*").Qual(corepb, read.Name+"Response"), Error()),
			)
		}
	})
	f.Line()

	// type <Core>UpdaterApi
	f.Comment(updaterApi + " proposes updates to the shard a worker runs for. Its methods have the")
	f.Comment("signatures of the client stub minus the shard id; a sharded request whose key is")
	f.Comment("outside the shard's bounds is rejected before anything is proposed. Unlike the")
	f.Comment("client stub, it does not fill ResponseMeta.RaftLogIndex.")
	f.Type().Id(updaterApi).InterfaceFunc(func(g *Group) {
		for _, update := range core.UpdateMethods {
			g.Id(update.Name).Params(
				Id("ctx").Qual("context", "Context"),
				Id("req").Op("*").Qual(corepb, update.Name+"Request"),
				Id("opts").Op("...").Qual(mrpcPkg, "CallOption"),
			).Params(
				List(Op("*").Qual(corepb, update.Name+"Response"), Error()),
			)
		}
	})
	f.Line()

	// type <Core>WorkerFactory, <Core>WorkerRegistration, <Core>AdapterOption
	f.Comment(factoryName + " builds one worker of " + core.Name + " from its env. It is called on every")
	f.Comment("worker start, so it must be cheap and must not block or do I/O.")
	f.Type().Id(factoryName).Func().Params(Id("env").Op("*").Id(envName)).Qual(monsteraPkg, "ShardWorker")
	f.Line()

	f.Comment(registrationName + " is one named worker of " + core.Name + ", with where it runs.")
	f.Type().Id(registrationName).Struct(
		Id("Name").String(),
		Id("Placement").Qual(monsteraPkg, "WorkerPlacement"),
		Id("New").Id(factoryName),
	)
	f.Line()

	f.Comment(optionName + " configures a " + adapterName + ".")
	f.Type().Id(optionName).Func().Params(Op("*").Id(adapterName))
	f.Line()

	f.Comment("With" + core.Name + "ShardWorker registers a worker of " + core.Name + " under name. By default")
	f.Comment("one instance runs on the leader of every shard of the core, exactly while it leads;")
	f.Comment("monstera.OnEveryReplica runs one on every replica instead.")
	f.Comment("The name identifies the worker in metrics and in NodeConfig.DisabledShardWorkers;")
	f.Comment("it may be used once per core.")
	f.Func().Id("With"+core.Name+"ShardWorker").Params(
		Id("name").String(),
		Id("factory").Id(factoryName),
		Id("opts").Op("...").Qual(monsteraPkg, "WorkerOption"),
	).Id(optionName).Block(
		Id("settings").Op(":=").Qual(monsteraPkg, "ApplyWorkerOptions").Call(Id("opts").Op("...")),
		Return(Func().Params(Id("a").Op("*").Id(adapterName)).Block(
			Id("a").Dot("workers").Op("=").Append(Id("a").Dot("workers"), Id(registrationName).Values(Dict{
				Id("Name"):      Id("name"),
				Id("Placement"): Id("settings").Dot("Placement"),
				Id("New"):       Id("factory"),
			})),
		)),
	)
	f.Line()

	// ShardWorkers: the adapter's side of monstera.ShardWorkerSource.
	f.Var().Id("_").Qual(monsteraPkg, "ShardWorkerSource").Op("=").Op("&").Id(adapterName).Values()
	f.Line()

	f.Comment("ShardWorkers lists the workers registered with With" + core.Name + "ShardWorker.")
	f.Func().Params(Id("a").Op("*").Id(adapterName)).Id("ShardWorkers").Params().Index().Qual(monsteraPkg, "ShardWorkerSpec").Block(
		Id("specs").Op(":=").Make(Index().Qual(monsteraPkg, "ShardWorkerSpec"), Len(Id("a").Dot("workers"))),
		For(List(Id("i"), Id("w")).Op(":=").Range().Id("a").Dot("workers")).Block(
			Id("specs").Index(Id("i")).Op("=").Qual(monsteraPkg, "ShardWorkerSpec").Values(Dict{
				Id("Name"):      Id("w").Dot("Name"),
				Id("Placement"): Id("w").Dot("Placement"),
				Id("New"): Func().Params(Id("host").Qual(monsteraPkg, "WorkerHost")).Qual(monsteraPkg, "ShardWorker").Block(
					Return(Id("w").Dot("New").Call(Id("a").Dot("newWorkerEnv").Call(Id("host")))),
				),
			}),
		),
		Return(Id("specs")),
	)
	f.Line()

	// newWorkerEnv
	f.Func().Params(Id("a").Op("*").Id(adapterName)).Id("newWorkerEnv").Params(
		Id("host").Qual(monsteraPkg, "WorkerHost"),
	).Op("*").Id(envName).Block(
		Return(Op("&").Id(envName).Values(Dict{
			Id("Shard"):     Id("host").Dot("Shard").Call(),
			Id("ReplicaId"): Id("host").Dot("ReplicaId").Call(),
			Id("Reader"): Op("&").Id(readerImpl).Values(Dict{
				Id("host"): Id("host"),
				// The validating wrapper runs Validate() on every request, as the
				// wire path does.
				Id("core"):       Id("New" + core.Name + "ValidatingCore").Call(Id("a").Dot(coreVarName)),
				Id("lowerBound"): Id("a").Dot("shardLowerBound"),
				Id("upperBound"): Id("a").Dot("shardUpperBound"),
			}),
			Id("Updater"): Op("&").Id(updaterImpl).Values(Dict{
				Id("host"):       Id("host"),
				Id("lowerBound"): Id("a").Dot("shardLowerBound"),
				Id("upperBound"): Id("a").Dot("shardUpperBound"),
			}),
			Id("Logger"): Id("host").Dot("Logger").Call(),
		})),
	)
	f.Line()

	// reader implementation
	f.Type().Id(readerImpl).Struct(
		Id("host").Qual(monsteraPkg, "WorkerHost"),
		Id("core").Qual(cfg.GoCode.OutputPackage, core.Name+"CoreApi"),
		Id("lowerBound").Qual(clusterPkg, "ShardKey"),
		Id("upperBound").Qual(clusterPkg, "ShardKey"),
	)
	f.Line()
	f.Var().Id("_").Id(readerApi).Op("=").Op("&").Id(readerImpl).Values()
	f.Line()

	for _, read := range core.ReadMethods {
		f.Func().Params(Id("r").Op("*").Id(readerImpl)).Id(read.Name).Params(
			Id("ctx").Qual("context", "Context"),
			Id("req").Op("*").Qual(corepb, read.Name+"Request"),
		).Params(
			List(Op("*").Qual(corepb, read.Name+"Response"), Error()),
		).BlockFunc(func(g *Group) {
			g.If(Err().Op(":=").Id("ctx").Dot("Err").Call(), Err().Op("!=").Nil()).Block(
				Return(Nil(), Err()),
			)
			// Validate before anything reads the payload: ShardKey() of an invalid
			// request is not safe to call.
			g.If(Err().Op(":=").Id("req").Dot("Validate").Call(), Err().Op("!=").Nil()).Block(
				Return(Nil(), Qual(mrpcPkg, "NewError").Call(Qual(mrpcPkg, "InvalidRequest"), Err().Dot("Error").Call())),
			)
			if read.Sharded {
				g.If(
					Err().Op(":=").Id("checkShardBounds").Call(Id("req").Dot("ShardKey").Call(), Id("r").Dot("lowerBound"), Id("r").Dot("upperBound")),
					Err().Op("!=").Nil(),
				).Block(
					Return(Nil(), Qual(mrpcPkg, "NewError").Call(Qual(mrpcPkg, "InvalidRequest"), Err().Dot("Error").Call())),
				)
			}
			g.Line()
			g.Id("now").Op(":=").Qual("time", "Now").Call().Dot("UnixNano").Call()
			g.Var().Id("resp").Op("*").Id(read.Name + "Response")
			g.Err().Op(":=").Id("r").Dot("host").Dot("ReadLocal").Call(
				Func().Params(Id("log").Op("*").Qual("log/slog", "Logger")).Error().Block(
					Var().Err().Error(),
					List(Id("resp"), Err()).Op("=").Id("r").Dot("core").Dot(read.Name).Call(
						Op("&").Id(read.Name+"Request").Values(Dict{
							Id("Payload"): Id("req"),
							Id("Now"):     Id("now"),
						}),
						Id("log"),
					),
					Return(Err()),
				),
			)
			g.If(Err().Op("!=").Nil()).Block(
				Return(Nil(), Err()),
			)
			g.If(Id("appErr").Op(":=").Id("nilifyIfEmpty").Call(Id("resp").Dot("ApplicationError")), Id("appErr").Op("!=").Nil()).Block(
				Return(Nil(), Id("appErr")),
			)
			g.Return(Id("resp").Dot("Payload"), Nil())
		})
		f.Line()
	}

	// updater implementation
	f.Type().Id(updaterImpl).Struct(
		Id("host").Qual(monsteraPkg, "WorkerHost"),
		Id("lowerBound").Qual(clusterPkg, "ShardKey"),
		Id("upperBound").Qual(clusterPkg, "ShardKey"),
	)
	f.Line()
	f.Var().Id("_").Id(updaterApi).Op("=").Op("&").Id(updaterImpl).Values()
	f.Line()

	for _, update := range core.UpdateMethods {
		f.Func().Params(Id("u").Op("*").Id(updaterImpl)).Id(update.Name).Params(
			Id("ctx").Qual("context", "Context"),
			Id("methodReq").Op("*").Qual(corepb, update.Name+"Request"),
			Id("opts").Op("...").Qual(mrpcPkg, "CallOption"),
		).Params(
			List(Op("*").Qual(corepb, update.Name+"Response"), Error()),
		).BlockFunc(func(g *Group) {
			g.Id("settings").Op(":=").Qual(mrpcPkg, "ApplyCallOptions").Call(Id("opts").Op("..."))
			g.Id("now").Op(":=").Qual("time", "Now").Call().Dot("UnixNano").Call()
			g.Line()

			g.If(
				Err().Op(":=").Id("methodReq").Dot("Validate").Call(),
				Err().Op("!=").Nil(),
			).Block(
				Return(Nil(), Qual(mrpcPkg, "NewError").Call(Qual(mrpcPkg, "InvalidRequest"), Err().Dot("Error").Call())),
			)
			if update.Sharded {
				g.If(
					Err().Op(":=").Id("checkShardBounds").Call(Id("methodReq").Dot("ShardKey").Call(), Id("u").Dot("lowerBound"), Id("u").Dot("upperBound")),
					Err().Op("!=").Nil(),
				).Block(
					Return(Nil(), Qual(mrpcPkg, "NewError").Call(Qual(mrpcPkg, "InvalidRequest"), Err().Dot("Error").Call())),
				)
			}
			g.Line()

			g.List(Id("methodReqBytes"), Err()).Op(":=").Id("methodReq").Dot("MarshalBinary").Call()
			g.If(Err().Op("!=").Nil()).Block(
				Return(Nil(), Qual("fmt", "Errorf").Call(Lit("failed to marshal request: %w"), Err())),
			)
			g.Id("rpcReq").Op(":=").Op("&").Qual(mrpcPkg, "Request").Values(Dict{
				Id("MethodNumber"):     Lit(update.Number),
				Id("Data"):             Id("methodReqBytes"),
				Id("Now"):              Id("now"),
				Id("IdempotencyToken"): Id("settings").Dot("IdempotencyToken"),
			})
			g.List(Id("rpcReqBytes"), Err()).Op(":=").Id("rpcReq").Dot("MarshalVT").Call()
			g.If(Err().Op("!=").Nil()).Block(
				Return(Nil(), Qual("fmt", "Errorf").Call(Lit("failed to marshal request: %w"), Err())),
			)
			g.Line()

			if update.Sharded {
				g.List(Id("respBytes"), Err()).Op(":=").Id("u").Dot("host").Dot("Propose").Call(
					Id("ctx"), Id("rpcReqBytes"), Id("methodReq").Dot("ShardKey").Call(), True(),
				)
			} else {
				g.List(Id("respBytes"), Err()).Op(":=").Id("u").Dot("host").Dot("Propose").Call(
					Id("ctx"), Id("rpcReqBytes"), Lit(0), False(),
				)
			}
			g.If(Err().Op("!=").Nil()).Block(
				Return(Nil(), Err()),
			)
			g.Line()

			g.Id("rpcResp").Op(":=").Op("&").Qual(mrpcPkg, "Response").Values()
			g.Err().Op("=").Id("rpcResp").Dot("UnmarshalVT").Call(Id("respBytes"))
			g.If(Err().Op("!=").Nil()).Block(
				Return(Nil(), Qual("fmt", "Errorf").Call(Lit("failed to unmarshal response: %w"), Err())),
			)
			g.Id("methodResp").Op(":=").Op("&").Qual(corepb, update.Name+"Response").Values()
			g.Err().Op("=").Id("methodResp").Dot("UnmarshalBinary").Call(Id("rpcResp").Dot("Data"))
			g.If(Err().Op("!=").Nil()).Block(
				Return(Nil(), Qual("fmt", "Errorf").Call(Lit("failed to unmarshal response: %w"), Err())),
			)
			g.Line()

			g.If(Id("settings").Dot("ResponseMeta").Op("!=").Nil()).Block(
				Op("*").Id("settings").Dot("ResponseMeta").Op("=").Qual(mrpcPkg, "ResponseMeta").Values(Dict{
					Id("Now"): Id("now"),
				}),
			)
			g.Return(Id("methodResp"), Id("nilifyIfEmpty").Call(Id("rpcResp").Dot("Error")))
		})
		f.Line()
	}
}
