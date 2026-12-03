package codegen

import (
	"fmt"

	. "github.com/dave/jennifer/jen" //lint:ignore ST1001 jen helpers are so much nicer to use with dot-importing
)

func GenerateStubs(cfg *MonsteraYaml) (string, error) {
	f := NewFilePath(cfg.GoCode.OutputPackage)
	f.HeaderComment(generatedCodeComment)
	f.ImportAlias(mrpcPkg, "mrpc")

	if len(cfg.Stubs) > 0 {
		generateNilifyIfEmpty(f)
	}

	// Nonclustered core adapter types are keyed by core name, so when several
	// stubs share a core the type is emitted only once.
	emittedAdapters := make(map[string]bool)

	for _, stub := range cfg.Stubs {
		cores, err := resolveStubCores(cfg, stub)
		if err != nil {
			return "", err
		}

		generateMonsteraStub(f, stub, cores, cfg)
		generateNonclusteredStub(f, stub, cores, cfg, emittedAdapters)
	}

	return fmt.Sprintf("%#v", f), nil
}

// generateNilifyIfEmpty emits the shared helper that converts an empty/OK
// rpc.Error into a nil error. It is package-level and must be emitted exactly
// once per file, regardless of how many stubs share it.
func generateNilifyIfEmpty(f *File) {
	f.Func().Id("nilifyIfEmpty").Params(
		Err().Op("*").Qual(mrpcPkg, "Error"),
	).Params(
		Error(),
	).Block(
		If(
			Err().Op("==").Nil().Op("||").Id("err.Code").Op("==").Qual(mrpcPkg, "ErrorCode_INVALID").Op("||").Id("err.Code").Op("==").Qual(mrpcPkg, "ErrorCode_OK"),
		).Block(
			Return(Nil()),
		).Else().Block(
			Return(Err()),
		),
	)
	f.Line()
}

func generateMonsteraStub(f *File, stub *MonsteraStub, cores []*MonsteraCore, cfg *MonsteraYaml) {
	stubType := stub.Name + "MonsteraStub"

	// type <Stub>
	f.Type().Id(stubType).StructFunc(func(g *Group) {
		g.Id("monsteraClient").Op("*").Qual(monsteraPkg, "Client")
	})
	apiName := stub.Name + "ClientApi"
	f.Var().Id("_").Qual(cfg.GoCode.OutputPackage, apiName).Op("=").Op("&").Id(stubType).Values()
	f.Line()

	stubReceiver := Id("s").Op("*").Id(stubType)

	for _, core := range cores {
		for _, read := range core.ReadMethods {
			f.Func().Params(stubReceiver).Id(read.Name).ParamsFunc(func(g *Group) {
				g.Id("ctx").Qual("context", "Context")
				g.Id("methodReq").Op("*").Qual(cfg.GoCode.CoreTypesPackage, read.Name+"Request")
				if !read.Sharded {
					g.Id("shardId").String()
				}
				g.Id("opts").Op("...").Qual(mrpcPkg, "CallOption")
			}).Params(
				List(
					Op("*").Qual(cfg.GoCode.CoreTypesPackage, read.Name+"Response"),
					Error(),
				),
			).BlockFunc(func(g *Group) {
				g.Id("settings").Op(":=").Qual(mrpcPkg, "ApplyCallOptions").Call(Id("opts").Op("..."))
				g.Id("now").Op(":=").Qual("time", "Now").Call().Dot("UnixNano").Call()
				g.Line()

				g.If(
					Err().Op(":=").Id("methodReq").Dot("Validate").Call(),
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual(mrpcPkg, "NewError").Call(
						Qual(mrpcPkg, "InvalidRequest"),
						Err().Dot("Error").Call(),
					)),
				)
				g.Line()

				g.List(Id("methodReqBytes"), Err()).Op(":=").Id("methodReq").Dot("MarshalBinary").Call()
				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual("fmt", "Errorf").Call(
						Lit("failed to marshal request: %w"),
						Err(),
					)),
				)
				g.Line()

				g.Id("rpcReq").Op(":=").Op("&").Qual(mrpcPkg, "Request").Values(Dict{
					Id("MethodNumber"):     Lit(read.Number),
					Id("Data"):             Id("methodReqBytes"),
					Id("Now"):              Id("now"),
					Id("IdempotencyToken"): Id("settings").Dot("IdempotencyToken"),
				})
				g.List(Id("rpcReqBytes"), Err()).Op(":=").Id("rpcReq").Dot("MarshalVT").Call()
				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual("fmt", "Errorf").Call(
						Lit("failed to marshal request: %w"),
						Err(),
					)),
				)
				g.Line()

				if read.Sharded {
					g.List(Id("clientResp"), Err()).Op(":=").Id("s.monsteraClient.Read").Call(
						Id("ctx"),
						Lit(core.Name),
						Id("methodReq").Dot("ShardKey").Call(),
						Lit(read.AllowReadFromFollowers),
						Id("rpcReqBytes"),
					)
				} else {
					g.Line()

					g.List(Id("clientResp"), Err()).Op(":=").Id("s.monsteraClient.ReadShard").Call(
						Id("ctx"),
						Lit(core.Name),
						Id("shardId"),
						Lit(read.AllowReadFromFollowers),
						Id("rpcReqBytes"),
					)
				}

				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Err()),
				)
				g.Line()

				g.Id("rpcResp").Op(":=").Op("&").Qual(mrpcPkg, "Response").Values()
				g.Err().Op("=").Id("rpcResp").Dot("UnmarshalVT").Call(Id("clientResp").Dot("Data"))
				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual("fmt", "Errorf").Call(
						Lit("failed to unmarshal response: %w"),
						Err(),
					)),
				)
				g.Id("methodResp").Op(":=").Op("&").Qual(cfg.GoCode.CoreTypesPackage, read.Name+"Response").Values()
				g.Err().Op("=").Id("methodResp").Dot("UnmarshalBinary").Call(Id("rpcResp").Dot("Data"))
				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual("fmt", "Errorf").Call(
						Lit("failed to unmarshal response: %w"),
						Err(),
					)),
				)
				g.Line()

				g.If(Id("settings").Dot("ResponseMeta").Op("!=").Nil()).Block(
					Op("*").Id("settings").Dot("ResponseMeta").Op("=").Qual(mrpcPkg, "ResponseMeta").Values(Dict{
						Id("Now"): Id("now"),
					}),
				)
				g.Line()

				g.Return(Id("methodResp"), Id("nilifyIfEmpty").Call(Id("rpcResp").Dot("Error")))
			})
			f.Line()
		}

		for _, update := range core.UpdateMethods {
			f.Func().Params(stubReceiver).Id(update.Name).ParamsFunc(func(g *Group) {
				g.Id("ctx").Qual("context", "Context")
				g.Id("methodReq").Op("*").Qual(cfg.GoCode.CoreTypesPackage, update.Name+"Request")
				if !update.Sharded {
					g.Id("shardId").String()
				}
				g.Id("opts").Op("...").Qual(mrpcPkg, "CallOption")
			}).Params(
				List(
					Op("*").Qual(cfg.GoCode.CoreTypesPackage, update.Name+"Response"),
					Error(),
				),
			).BlockFunc(func(g *Group) {
				g.Id("settings").Op(":=").Qual(mrpcPkg, "ApplyCallOptions").Call(Id("opts").Op("..."))
				g.Id("now").Op(":=").Qual("time", "Now").Call().Dot("UnixNano").Call()
				g.Line()

				g.If(
					Err().Op(":=").Id("methodReq").Dot("Validate").Call(),
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual(mrpcPkg, "NewError").Call(
						Qual(mrpcPkg, "InvalidRequest"),
						Err().Dot("Error").Call(),
					)),
				)
				g.Line()

				g.List(Id("methodReqBytes"), Err()).Op(":=").Id("methodReq").Dot("MarshalBinary").Call()
				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual("fmt", "Errorf").Call(
						Lit("failed to marshal request: %w"),
						Err(),
					)),
				)
				g.Line()

				g.Id("rpcReq").Op(":=").Op("&").Qual(mrpcPkg, "Request").Values(Dict{
					Id("MethodNumber"):     Lit(update.Number),
					Id("Data"):             Id("methodReqBytes"),
					Id("Now"):              Id("now"),
					Id("IdempotencyToken"): Id("settings").Dot("IdempotencyToken"),
				})
				g.List(Id("rpcReqBytes"), Err()).Op(":=").Id("rpcReq").Dot("MarshalVT").Call()
				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual("fmt", "Errorf").Call(
						Lit("failed to marshal request: %w"),
						Err(),
					)),
				)
				g.Line()

				if update.Sharded {
					g.List(Id("clientResp"), Err()).Op(":=").Id("s.monsteraClient.Update").Call(
						Id("ctx"),
						Lit(core.Name),
						Id("methodReq").Dot("ShardKey").Call(),
						Id("rpcReqBytes"),
					)
				} else {
					g.Line()

					g.List(Id("clientResp"), Err()).Op(":=").Id("s.monsteraClient.UpdateShard").Call(
						Id("ctx"),
						Lit(core.Name),
						Id("shardId"),
						Id("rpcReqBytes"),
					)
				}

				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Err()),
				)
				g.Line()

				g.Id("rpcResp").Op(":=").Op("&").Qual(mrpcPkg, "Response").Values()
				g.Err().Op("=").Id("rpcResp").Dot("UnmarshalVT").Call(Id("clientResp").Dot("Data"))
				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual("fmt", "Errorf").Call(
						Lit("failed to unmarshal response: %w"),
						Err(),
					)),
				)
				g.Id("methodResp").Op(":=").Op("&").Qual(cfg.GoCode.CoreTypesPackage, update.Name+"Response").Values()
				g.Err().Op("=").Id("methodResp").Dot("UnmarshalBinary").Call(Id("rpcResp").Dot("Data"))
				g.If(
					Err().Op("!=").Nil(),
				).Block(
					Return(Id("nil"), Qual("fmt", "Errorf").Call(
						Lit("failed to unmarshal response: %w"),
						Err(),
					)),
				)
				g.Line()

				g.If(Id("settings").Dot("ResponseMeta").Op("!=").Nil()).Block(
					Op("*").Id("settings").Dot("ResponseMeta").Op("=").Qual(mrpcPkg, "ResponseMeta").Values(Dict{
						Id("Now"):          Id("now"),
						Id("RaftLogIndex"): Id("clientResp").Dot("RaftLogIndex"),
					}),
				)
				g.Line()

				g.Return(Id("methodResp"), Id("nilifyIfEmpty").Call(Id("rpcResp").Dot("Error")))
			})
			f.Line()
		}
	}

	// func ListShards()
	f.Func().Params(stubReceiver).Id("ListShards").Params(
		Id("applicationName").String(),
	).Params(
		List(Index().String(), Error()),
	).BlockFunc(func(g *Group) {
		g.List(Id("shards"), Err()).Op(":=").Id("s").Dot("monsteraClient").Dot("ListShards").Call(Id("applicationName"))
		g.If(Err().Op("!=").Nil()).Block(
			Return(Id("nil"), Err()),
		)
		g.Id("shardIds").Op(":=").Make(Index().String(), Len(Id("shards")))
		g.For(Id("i").Op(":=").Range().Id("shards")).Block(
			Id("shardIds").Index(Id("i")).Op("=").Id("shards").Index(Id("i")).Dot("Id"),
		)
		g.Return(Id("shardIds"), Nil())
	})
	f.Line()

	// func New<Stub>
	f.Func().Id("New" + stubType).Params(
		Id("monsteraClient").Op("*").Qual(monsteraPkg, "Client"),
	).Params(
		Op("*").Id(stubType),
	).Block(
		Return(
			Op("&").Id(stubType).Values(
				Id("monsteraClient").Op(":").Id("monsteraClient"),
			)),
	)
	f.Line()
}

func generateNonclusteredStub(f *File, stub *MonsteraStub, cores []*MonsteraCore, cfg *MonsteraYaml, emittedAdapters map[string]bool) {
	adapterTypeName := func(coreName string) string {
		return firstCharToLower(coreName) + "CoreNonclusteredAdapter"
	}

	// Core adapters for internal shards. Keyed by core name, shared between
	// stubs: emit each one only once per file.
	for _, core := range cores {
		if emittedAdapters[core.Name] {
			continue
		}
		emittedAdapters[core.Name] = true
		f.Type().Id(adapterTypeName(core.Name)).StructFunc(func(g *Group) {
			g.Id("core").Qual(cfg.GoCode.OutputPackage, core.Name+"CoreApi")
			g.Id("mu").Qual("sync", "RWMutex")
			g.Id("id").String()
			g.Id("lowerBound").Qual(clusterPkg, "ShardKey")
			g.Id("upperBound").Qual(clusterPkg, "ShardKey")
			g.Id("workers").Index().Id(core.Name + "WorkerRegistration")
		})
		f.Line()
	}

	// type <Stub>NonclusteredApplicationCoresFactory
	applicationCoresFactoryType := stub.Name + "NonclusteredApplicationCoresFactory"
	f.Type().Id(applicationCoresFactoryType).StructFunc(func(g *Group) {
		for _, core := range cores {
			g.Id(core.Name+"CoreFactoryFunc").Func().Params(Id("shardId").String(), Id("lowerBound").Qual(clusterPkg, "ShardKey"), Id("upperBound").Qual(clusterPkg, "ShardKey")).Qual(cfg.GoCode.OutputPackage, core.Name+"CoreApi")
			g.Comment("Workers of " + core.Name + ", started by the stub's Start for every shard. The stub")
			g.Comment("has one replica per shard, so a worker runs once per shard whatever its placement.")
			g.Id(core.Name + "Workers").Index().Id(core.Name + "WorkerRegistration")
		}
	})

	stubType := stub.Name + "NonclusteredStub"

	// type <Stub>
	f.Type().Id(stubType).StructFunc(func(g *Group) {
		for _, core := range cores {
			g.Id(firstCharToLower(core.Name) + "Cores").Index().Op("*").Id(adapterTypeName(core.Name))
		}
		g.Id("logger").Op("*").Qual("log/slog", "Logger")
		g.Id("workersMu").Qual("sync", "Mutex")
		g.Id("workers").Op("*").Qual(monsteraPkg, "StandaloneWorkers")
	})
	apiName := stub.Name + "ClientApi"
	f.Var().Id("_").Qual(cfg.GoCode.OutputPackage, apiName).Op("=").Op("&").Id(stubType).Values()
	f.Line()

	stubReceiver := Id("s").Op("*").Qual(cfg.GoCode.OutputPackage, stubType)

	findAdapterMethodName := func(coreName string) string {
		return "find" + coreName + "Adapter"
	}

	// findCoreAdapter finds the shard owning shardKey via binary search: the
	// shards in s.<core>Cores are sorted and contiguous by construction (see
	// New<Stub>), so the candidate is the shard immediately before the first
	// one whose lowerBound exceeds shardKey.
	for _, core := range cores {
		if !coreHasShardedMethod(core) {
			continue
		}

		adapterField := firstCharToLower(core.Name) + "Cores"

		f.Func().Params(stubReceiver).Id(findAdapterMethodName(core.Name)).Params(
			Id("shardKey").Qual(clusterPkg, "ShardKey"),
		).Params(
			Op("*").Id(adapterTypeName(core.Name)),
			Error(),
		).BlockFunc(func(g *Group) {
			g.Id("adapters").Op(":=").Id("s").Dot(adapterField)
			g.Id("i").Op(":=").Qual("sort", "Search").Call(
				Len(Id("adapters")),
				Func().Params(Id("i").Int()).Bool().Block(
					Return(Id("adapters").Index(Id("i")).Dot("lowerBound").Op(">").Id("shardKey")),
				),
			)
			g.If(Id("i").Op(">").Lit(0)).BlockFunc(func(g *Group) {
				g.Id("candidate").Op(":=").Id("adapters").Index(Id("i").Op("-").Lit(1))
				g.If(Id("shardKey").Op("<=").Id("candidate").Dot("upperBound")).Block(
					Return(Id("candidate"), Nil()),
				)
			})
			g.Return(Nil(), Qual("fmt", "Errorf").Call(Lit("no shard found for shardKey: %s"), Id("shardKey")))
		})
		f.Line()
	}

	for _, core := range cores {
		for _, read := range core.ReadMethods {
			f.Func().Params(stubReceiver).Id(read.Name).ParamsFunc(func(g *Group) {
				g.Id("ctx").Qual("context", "Context")
				g.Id("req").Op("*").Qual(cfg.GoCode.CoreTypesPackage, read.Name+"Request")
				if !read.Sharded {
					g.Id("shardId").String()
				}
				g.Id("opts").Op("...").Qual(mrpcPkg, "CallOption")
			}).Params(
				List(
					Op("*").Qual(cfg.GoCode.CoreTypesPackage, read.Name+"Response"),
					Error(),
				),
			).BlockFunc(func(g *Group) {
				g.Id("settings").Op(":=").Qual(mrpcPkg, "ApplyCallOptions").Call(Id("opts").Op("..."))
				g.Id("now").Op(":=").Qual("time", "Now").Call().Dot("UnixNano").Call()
				g.Line()

				respMetaCapture := If(Id("settings").Dot("ResponseMeta").Op("!=").Nil()).Block(
					Op("*").Id("settings").Dot("ResponseMeta").Op("=").Qual(mrpcPkg, "ResponseMeta").Values(Dict{
						Id("Now"): Id("now"),
					}),
				)

				if read.Sharded {
					g.Id("shardKey").Op(":=").Id("req").Dot("ShardKey").Call()
					g.List(Id("adapter"), Err()).Op(":=").Id("s").Dot(findAdapterMethodName(core.Name)).Call(Id("shardKey"))
					g.If(Err().Op("!=").Nil()).Block(
						Return(Nil(), Err()),
					)
					g.Line()

					g.Id("adapter").Dot("mu").Dot("RLock").Call()
					g.Defer().Id("adapter").Dot("mu").Dot("RUnlock").Call()
					g.Line()

					g.List(Id("resp"), Err()).Op(":=").Id("adapter").Dot("core").Dot(read.Name).Call(
						Op("&").Qual(mrpcPkg, "ReadRequest").Index(Op("*").Qual(cfg.GoCode.CoreTypesPackage, read.Name+"Request")).Values(Dict{
							Id("Payload"): Id("req"),
							Id("Now"):     Id("now"),
						}),
						Id("s").Dot("logger"),
					)
					g.If(Err().Op("!=").Nil()).Block(
						Return(Nil(), Err()),
					)
					g.Err().Op("=").Id("nilifyIfEmpty").Call(Id("resp").Dot("ApplicationError"))
					g.If(Err().Op("!=").Nil()).Block(
						Return(Nil(), Err()),
					)
					g.Add(respMetaCapture)
					g.Return(Id("resp").Dot("Payload"), Nil())
				} else {
					g.For(List(Id("_"), Id("adapter")).Op(":=").Range().Id("s").Dot(firstCharToLower(core.Name) + "Cores")).Block(
						If(Id("adapter").Dot("id").Op("==").Id("shardId")).Block(
							Id("adapter").Dot("mu").Dot("RLock").Call(),
							Defer().Id("adapter").Dot("mu").Dot("RUnlock").Call(),
							Line(),
							List(Id("resp"), Err()).Op(":=").Id("adapter").Dot("core").Dot(read.Name).Call(
								Op("&").Qual(mrpcPkg, "ReadUnshardedRequest").Index(Op("*").Qual(cfg.GoCode.CoreTypesPackage, read.Name+"Request")).Values(Dict{
									Id("Payload"): Id("req"),
									Id("Now"):     Id("now"),
								}),
								Id("s").Dot("logger"),
							),
							If(Err().Op("!=").Nil()).Block(
								Return(Nil(), Err()),
							),
							Err().Op("=").Id("nilifyIfEmpty").Call(Id("resp").Dot("ApplicationError")),
							If(Err().Op("!=").Nil()).Block(
								Return(Nil(), Err()),
							),
							respMetaCapture,
							Return(Id("resp").Dot("Payload"), Nil()),
						),
					)
					g.Line()

					g.Return(List(Nil(), Qual("fmt", "Errorf").Call(Lit("no shard found for shardId: %s"), Id("shardId"))))
				}
			})
			f.Line()
		}

		for _, update := range core.UpdateMethods {
			f.Func().Params(stubReceiver).Id(update.Name).ParamsFunc(func(g *Group) {
				g.Id("ctx").Qual("context", "Context")
				g.Id("req").Op("*").Qual(cfg.GoCode.CoreTypesPackage, update.Name+"Request")
				if !update.Sharded {
					g.Id("shardId").String()
				}
				g.Id("opts").Op("...").Qual(mrpcPkg, "CallOption")
			}).Params(
				List(
					Op("*").Qual(cfg.GoCode.CoreTypesPackage, update.Name+"Response"),
					Error(),
				),
			).BlockFunc(func(g *Group) {
				g.Id("settings").Op(":=").Qual(mrpcPkg, "ApplyCallOptions").Call(Id("opts").Op("..."))
				g.Id("now").Op(":=").Qual("time", "Now").Call().Dot("UnixNano").Call()
				g.Line()

				respMetaCapture := If(Id("settings").Dot("ResponseMeta").Op("!=").Nil()).Block(
					Op("*").Id("settings").Dot("ResponseMeta").Op("=").Qual(mrpcPkg, "ResponseMeta").Values(Dict{
						Id("Now"): Id("now"),
					}),
				)

				if update.Sharded {
					g.Id("shardKey").Op(":=").Id("req").Dot("ShardKey").Call()
					g.List(Id("adapter"), Err()).Op(":=").Id("s").Dot(findAdapterMethodName(core.Name)).Call(Id("shardKey"))
					g.If(Err().Op("!=").Nil()).Block(
						Return(Nil(), Err()),
					)
					g.Line()

					g.Id("adapter").Dot("mu").Dot("Lock").Call()
					g.Defer().Id("adapter").Dot("mu").Dot("Unlock").Call()
					g.Line()

					g.List(Id("resp"), Err()).Op(":=").Id("adapter").Dot("core").Dot(update.Name).Call(
						Op("&").Qual(mrpcPkg, "UpdateRequest").Index(Op("*").Qual(cfg.GoCode.CoreTypesPackage, update.Name+"Request")).Values(Dict{
							Id("Payload"): Id("req"),
							Id("Now"):     Id("now"),
						}),
						Id("s").Dot("logger"),
					)
					g.If(Err().Op("!=").Nil()).Block(
						Return(Nil(), Err()),
					)
					g.Err().Op("=").Id("nilifyIfEmpty").Call(Id("resp").Dot("ApplicationError"))
					g.If(Err().Op("!=").Nil()).Block(
						Return(Nil(), Err()),
					)
					g.Add(respMetaCapture)
					g.Return(Id("resp").Dot("Payload"), Nil())
				} else {
					g.For(List(Id("_"), Id("adapter")).Op(":=").Range().Id("s").Dot(firstCharToLower(core.Name) + "Cores")).Block(
						If(Id("adapter").Dot("id").Op("==").Id("shardId")).Block(
							Id("adapter").Dot("mu").Dot("Lock").Call(),
							Defer().Id("adapter").Dot("mu").Dot("Unlock").Call(),
							Line(),
							List(Id("resp"), Err()).Op(":=").Id("adapter").Dot("core").Dot(update.Name).Call(
								Op("&").Qual(mrpcPkg, "UpdateUnshardedRequest").Index(Op("*").Qual(cfg.GoCode.CoreTypesPackage, update.Name+"Request")).Values(Dict{
									Id("Payload"): Id("req"),
									Id("Now"):     Id("now"),
								}),
								Id("s").Dot("logger"),
							),
							If(Err().Op("!=").Nil()).Block(
								Return(Nil(), Err()),
							),
							Err().Op("=").Id("nilifyIfEmpty").Call(Id("resp").Dot("ApplicationError")),
							If(Err().Op("!=").Nil()).Block(
								Return(Nil(), Err()),
							),
							respMetaCapture,
							Return(Id("resp").Dot("Payload"), Nil()),
						),
					)
					g.Line()

					g.Return(List(Nil(), Qual("fmt", "Errorf").Call(Lit("no shard found for shardId: %s"), Id("shardId"))))
				}

			})
			f.Line()
		}
	}

	// func ListShards()
	f.Func().Params(stubReceiver).Id("ListShards").Params(
		Id("applicationName").String(),
	).Params(
		List(Index().String(), Error()),
	).BlockFunc(func(g *Group) {
		g.Switch(Id("applicationName")).BlockFunc(func(g *Group) {
			for _, core := range cores {
				adapters := firstCharToLower(core.Name) + "Cores"
				g.Case(Lit(core.Name)).Block(
					Id("shardIds").Op(":=").Make(Index().String(), Len(Id("s").Dot(adapters))),
					For(Id("i").Op(":=").Range().Id("s").Dot(adapters)).Block(
						Id("shardIds").Index(Id("i")).Op("=").Id("s").Dot(adapters).Index(Id("i")).Dot("id"),
					),
					Return(List(Id("shardIds"), Nil())),
				)
			}
			g.Default().Block(
				Return(List(Nil(), Qual("fmt", "Errorf").Call(Lit("application not found: %s"), Id("applicationName")))),
			)
		})
	})
	f.Line()

	// func Start() / Stop(): host the shard workers registered in the factory.
	f.Comment("Start starts the shard workers registered in the cores factory, one instance per")
	f.Comment("shard. Every shard is always led and ACTIVE here, so a worker runs from Start until")
	f.Comment("Stop, restarted with backoff if it fails. Its updates are serialized with every")
	f.Comment("other write to the shard. Calling Start again is a no-op.")
	f.Func().Params(stubReceiver).Id("Start").Params().BlockFunc(func(g *Group) {
		g.Id("s").Dot("workersMu").Dot("Lock").Call()
		g.Defer().Id("s").Dot("workersMu").Dot("Unlock").Call()
		g.If(Id("s").Dot("workers").Op("!=").Nil()).Block(Return())
		g.Id("workers").Op(":=").Qual(monsteraPkg, "NewStandaloneWorkers").Call(Id("s").Dot("logger"))
		g.Line()
		for _, core := range cores {
			adapterField := firstCharToLower(core.Name) + "Cores"
			g.For(List(Id("_"), Id("adapter")).Op(":=").Range().Id("s").Dot(adapterField)).Block(
				If(Len(Id("adapter").Dot("workers")).Op("==").Lit(0)).Block(Continue()),
				Id("adapter").Op(":=").Id("adapter"),
				Comment("The same adapter a clustered node uses builds the env and dispatches proposals."),
				Id("coreAdapter").Op(":=").Id("New"+core.Name+"CoreAdapter").Call(
					Id("adapter").Dot("id"), Id("adapter").Dot("id"), Id("adapter").Dot("id"),
					Id("adapter").Dot("lowerBound"), Id("adapter").Dot("upperBound"), Id("adapter").Dot("core"),
				),
				Id("coreAdapter").Dot("workers").Op("=").Id("adapter").Dot("workers"),
				Id("workers").Dot("Add").Call(Qual(monsteraPkg, "StandaloneShard").Values(Dict{
					Id("Shard"): Op("&").Qual(clusterPkg, "Shard").Values(Dict{
						Id("Id"):         Id("adapter").Dot("id"),
						Id("LowerBound"): Uint32().Call(Id("adapter").Dot("lowerBound")),
						Id("UpperBound"): Uint32().Call(Id("adapter").Dot("upperBound")),
						Id("State"):      Qual(clusterPkg, "ShardState_SHARD_STATE_ACTIVE"),
					}),
					Id("ReplicaId"): Id("adapter").Dot("id"),
					Id("Specs"):     Id("coreAdapter").Dot("ShardWorkers").Call(),
					Id("Propose"): Func().Params(
						Id("ctx").Qual("context", "Context"),
						Id("rpcRequest").Index().Byte(),
						Id("key").Qual(clusterPkg, "ShardKey"),
						Id("hasKey").Bool(),
					).Params(Index().Byte(), Error()).Block(
						Id("adapter").Dot("mu").Dot("Lock").Call(),
						Defer().Id("adapter").Dot("mu").Dot("Unlock").Call(),
						// No Raft here: the standalone propose path has no log index.
						List(Id("resp"), Err()).Op(":=").Id("coreAdapter").Dot("Update").Call(Lit(0), Id("rpcRequest"), Id("s").Dot("logger")),
						If(Err().Op("!=").Nil()).Block(Return(Nil(), Err())),
						Return(Id("resp").Dot("Data"), Nil()),
					),
					Id("ReadLocal"): Func().Params(
						Id("fn").Func().Params(Id("log").Op("*").Qual("log/slog", "Logger")).Error(),
					).Error().Block(
						Id("adapter").Dot("mu").Dot("RLock").Call(),
						Defer().Id("adapter").Dot("mu").Dot("RUnlock").Call(),
						Return(Id("fn").Call(Id("s").Dot("logger"))),
					),
				})),
			)
		}
		g.Line()
		g.Id("workers").Dot("Start").Call()
		g.Id("s").Dot("workers").Op("=").Id("workers")
	})
	f.Line()

	f.Comment("Stop stops the shard workers started by Start and waits for them (bounded).")
	f.Comment("Calling Stop without Start, or twice, is a no-op.")
	f.Func().Params(stubReceiver).Id("Stop").Params().Block(
		Id("s").Dot("workersMu").Dot("Lock").Call(),
		Id("workers").Op(":=").Id("s").Dot("workers"),
		Id("s").Dot("workers").Op("=").Nil(),
		Id("s").Dot("workersMu").Dot("Unlock").Call(),
		If(Id("workers").Op("!=").Nil()).Block(
			Id("workers").Dot("Stop").Call(),
		),
	)
	f.Line()

	// func New<Stub>()
	f.Func().Id("New"+stubType).Params(
		Id("shardsPerApp").Int(),
		Id("coresFactory").Op("*").Id(applicationCoresFactoryType),
		Id("logger").Op("*").Qual("log/slog", "Logger"),
	).Params(
		Op("*").Id(stubType),
	).BlockFunc(func(g *Group) {
		// Shards must evenly partition the 4-byte keyspace: a shardsPerApp
		// that does not divide 2^32 would leave the top of the keyspace
		// unroutable, and there is no cluster config Validate() in this mode
		// to catch it.
		g.If(
			Id("shardsPerApp").Op("<").Lit(1).
				Op("||").Int64().Call(Id("shardsPerApp")).Op(">").Int64().Call(Qual(clusterPkg, "KeyspacePerApplication")).
				Op("||").Id("shardsPerApp").Op("&").Parens(Id("shardsPerApp").Op("-").Lit(1)).Op("!=").Lit(0),
		).Block(
			Panic(Qual("fmt", "Sprintf").Call(
				Lit("shardsPerApp must be a power of 2 between 1 and 2^32, got %d"),
				Id("shardsPerApp"),
			)),
		)
		g.Line()

		g.If(Id("logger").Op("==").Nil()).Block(
			Id("logger").Op("=").Qual("log/slog", "Default").Call(),
		)
		g.Line()

		for _, core := range cores {
			g.Id(firstCharToLower(core.Name)+"Cores").Op(":=").Make(Index().Op("*").Id(adapterTypeName(core.Name)), Id("shardsPerApp"))
		}
		g.Line()

		g.Id("shardSize").Op(":=").Int64().Call(Qual(clusterPkg, "KeyspacePerApplication")).Op("/").Int64().Call(Id("shardsPerApp"))

		g.For(Id("i").Op(":=").Lit(0), Id("i").Op("<").Id("shardsPerApp"), Id("i").Op("++")).BlockFunc(func(g *Group) {
			g.Id("lowerBound").Op(":=").Qual(clusterPkg, "ShardKey").Call(Int64().Call(Id("i")).Op("*").Id("shardSize"))
			g.Id("upperBound").Op(":=").Qual(clusterPkg, "ShardKey").Call(Int64().Call(Id("i").Op("+").Lit(1)).Op("*").Id("shardSize").Op("-").Lit(1))
			g.Line()

			g.List(Id("sl"), Id("su")).Op(":=").Qual(clusterPkg, "ShortenBounds").Call(Id("lowerBound").Dot("Bytes").Call(), Id("upperBound").Dot("Bytes").Call())
			g.Line()

			for _, core := range cores {
				shardIdVarName := firstCharToLower(core.Name) + "ShardId"
				g.Id(shardIdVarName).Op(":=").Qual("fmt", "Sprintf").Call(Lit("%s_%x_%x"), Lit(core.Name), Id("sl"), Id("su"))
				g.Id(firstCharToLower(core.Name)+"Cores").Index(Id("i")).Op("=").Op("&").Id(adapterTypeName(core.Name)).Values(
					Id("core").Op(":").Id("coresFactory").Dot(core.Name+"CoreFactoryFunc").Call(Id(shardIdVarName), Id("lowerBound"), Id("upperBound")),
					Id("id").Op(":").Id(shardIdVarName),
					Id("lowerBound").Op(":").Id("lowerBound"),
					Id("upperBound").Op(":").Id("upperBound"),
					Id("workers").Op(":").Id("coresFactory").Dot(core.Name+"Workers"),
				)
				g.Line()
			}
		})

		g.Return(
			Op("&").Id(stubType).ValuesFunc(func(g *Group) {
				for _, core := range cores {
					g.Id(firstCharToLower(core.Name) + "Cores").Op(":").Id(firstCharToLower(core.Name) + "Cores")
				}
				g.Id("logger").Op(":").Id("logger")
			}))
	})
}
