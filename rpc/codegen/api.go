package codegen

import (
	"fmt"

	. "github.com/dave/jennifer/jen" //lint:ignore ST1001 jen helpers are so much nicer to use with dot-importing
)

func GenerateCoreApis(cfg *MonsteraYaml) (string, error) {
	f := NewFilePath(cfg.GoCode.OutputPackage)
	f.HeaderComment(generatedCodeComment)
	f.ImportAlias(mrpcPkg, "mrpc")

	// Generate request and response type aliases
	for _, core := range cfg.Cores {
		for _, method := range core.ReadMethods {
			requestName := "ReadRequest"
			if !method.Sharded {
				requestName = "ReadUnshardedRequest"
			}
			f.Type().Id(method.Name+"Request").Op("=").Qual(mrpcPkg, requestName).Index(Op("*").Qual(cfg.GoCode.CoreTypesPackage, method.Name+"Request"))
			f.Type().Id(method.Name+"Response").Op("=").Qual(mrpcPkg, "ReadResponse").Index(Op("*").Qual(cfg.GoCode.CoreTypesPackage, method.Name+"Response"))
		}
		for _, method := range core.UpdateMethods {
			requestName := "UpdateRequest"
			if !method.Sharded {
				requestName = "UpdateUnshardedRequest"
			}
			f.Type().Id(method.Name+"Request").Op("=").Qual(mrpcPkg, requestName).Index(Op("*").Qual(cfg.GoCode.CoreTypesPackage, method.Name+"Request"))
			f.Type().Id(method.Name+"Response").Op("=").Qual(mrpcPkg, "UpdateResponse").Index(Op("*").Qual(cfg.GoCode.CoreTypesPackage, method.Name+"Response"))
		}
	}
	f.Line()

	// Generate stub APIs
	for _, stub := range cfg.Stubs {
		cores, err := resolveStubCores(cfg, stub)
		if err != nil {
			return "", err
		}

		generateStubApi(f, stub, cores, cfg)
	}

	// Generate core APIs
	for _, core := range cfg.Cores {
		generateCoreApi(f, core)
	}

	return fmt.Sprintf("%#v", f), nil
}

func generateCoreApi(f *File, core *MonsteraCore) {
	apiName := core.Name + "CoreApi"
	f.Type().Id(apiName).InterfaceFunc(func(g *Group) {
		g.Id("AppliedIndex").Params().Params(Uint64(), Error())
		g.Id("Snapshot").Params().Qual(monsteraPkg, "ApplicationCoreSnapshot")
		g.Id("Restore").Params(Id("readers").Op("...").Qual("io", "ReadCloser")).Error()
		g.Id("Close").Params()

		// Every method — read and update alike — gains a *slog.Logger: the
		// core diagnostic log (see docs/logging.md). It buffers instead of
		// writing immediately, so it survives however the method returns;
		// the framework decides what happens to it afterward. Read methods
		// never see a "replay" tag on their lines (Read is never part of
		// raft log replay), but the parameter shape is otherwise identical.
		for _, method := range core.ReadMethods {
			g.Id(method.Name).Params(
				Id("req").Op("*").Id(method.Name+"Request"),
				Id("log").Op("*").Qual("log/slog", "Logger"),
			).Params(
				List(
					Op("*").Id(method.Name+"Response"),
					Error(),
				),
			)
		}
		for _, method := range core.UpdateMethods {
			g.Id(method.Name).Params(
				Id("req").Op("*").Id(method.Name+"Request"),
				Id("log").Op("*").Qual("log/slog", "Logger"),
			).Params(
				List(
					Op("*").Id(method.Name+"Response"),
					Error(),
				),
			)
		}
	})
	f.Line()
}

func generateStubApi(f *File, stub *MonsteraStub, cores []*MonsteraCore, cfg *MonsteraYaml) {
	apiName := stub.Name + "ClientApi"
	f.Type().Id(apiName).InterfaceFunc(func(g *Group) {
		for _, core := range cores {
			for _, read := range core.ReadMethods {
				generateStubApiMethod(g, read.Name, read.Sharded, cfg)
			}
			for _, update := range core.UpdateMethods {
				generateStubApiMethod(g, update.Name, update.Sharded, cfg)
			}
			g.Line()
		}
		g.Line()
		g.Id("ListShards").Params(Id("applicationName").String()).Params(List(Index().String(), Error()))
	})
}

func generateStubApiMethod(g *Group, method string, sharded bool, cfg *MonsteraYaml) {
	if sharded {
		g.Id(method).Params(
			Id("ctx").Qual("context", "Context"),
			Id("req").Op("*").Qual(cfg.GoCode.CoreTypesPackage, method+"Request"),
			Id("opts").Op("...").Qual(mrpcPkg, "CallOption"),
		).Params(
			List(
				Op("*").Qual(cfg.GoCode.CoreTypesPackage, method+"Response"),
				Error(),
			),
		)
	} else {
		g.Id(method).Params(
			Id("ctx").Qual("context", "Context"),
			Id("req").Op("*").Qual(cfg.GoCode.CoreTypesPackage, method+"Request"),
			Id("shardId").String(),
			Id("opts").Op("...").Qual(mrpcPkg, "CallOption"),
		).Params(
			List(
				Op("*").Qual(cfg.GoCode.CoreTypesPackage, method+"Response"),
				Error(),
			),
		)
	}
}
