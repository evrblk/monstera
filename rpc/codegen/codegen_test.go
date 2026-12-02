package codegen

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// validYaml returns a valid manifest with two cores and two stubs that share
// CoreA — the sharing exercises the once-per-file emission of shared
// declarations.
func validYaml() *MonsteraYaml {
	return &MonsteraYaml{
		GoCode: &GoCode{
			OutputPackage:    "github.com/example/app/codegen",
			CoreTypesPackage: "github.com/example/app/corepb",
		},
		Cores: []*MonsteraCore{
			{
				Name: "CoreA",
				ReadMethods: []*ReadMethod{
					{Name: "GetA", Number: 1, Sharded: true},
					{Name: "ListA", Number: 2, Sharded: false},
				},
				UpdateMethods: []*UpdateMethod{
					{Name: "PutA", Number: 1, Sharded: true},
				},
			},
			{
				Name: "CoreB",
				ReadMethods: []*ReadMethod{
					{Name: "GetB", Number: 1, Sharded: true},
				},
				UpdateMethods: []*UpdateMethod{
					{Name: "PutB", Number: 1, Sharded: false},
				},
			},
		},
		Stubs: []*MonsteraStub{
			{Name: "First", Cores: []string{"CoreA", "CoreB"}},
			{Name: "Second", Cores: []string{"CoreA"}},
		},
	}
}

func TestValidateAcceptsValidManifest(t *testing.T) {
	require.NoError(t, validYaml().Validate())
}

func TestValidateRejectsInvalidManifests(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(cfg *MonsteraYaml)
		wantErr string
	}{
		{
			name:    "missing go_code",
			mutate:  func(cfg *MonsteraYaml) { cfg.GoCode = nil },
			wantErr: "go_code section is required",
		},
		{
			name:    "missing output_package",
			mutate:  func(cfg *MonsteraYaml) { cfg.GoCode.OutputPackage = "" },
			wantErr: "output_package is required",
		},
		{
			name: "equal packages",
			mutate: func(cfg *MonsteraYaml) {
				cfg.GoCode.CoreTypesPackage = cfg.GoCode.OutputPackage
			},
			wantErr: "must be different packages",
		},
		{
			name:    "no cores",
			mutate:  func(cfg *MonsteraYaml) { cfg.Cores = nil },
			wantErr: "at least one core is required",
		},
		{
			name:    "duplicate core name",
			mutate:  func(cfg *MonsteraYaml) { cfg.Cores[1].Name = "CoreA" },
			wantErr: "duplicate core",
		},
		{
			name:    "core name not an exported identifier",
			mutate:  func(cfg *MonsteraYaml) { cfg.Cores[0].Name = "get-lock" },
			wantErr: "must be a valid exported Go identifier",
		},
		{
			name:    "method name not an exported identifier",
			mutate:  func(cfg *MonsteraYaml) { cfg.Cores[0].ReadMethods[0].Name = "getA" },
			wantErr: "must be a valid exported Go identifier",
		},
		{
			name:    "missing method_number",
			mutate:  func(cfg *MonsteraYaml) { cfg.Cores[0].ReadMethods[0].Number = 0 },
			wantErr: "needs an explicit method_number",
		},
		{
			name:    "duplicate read method_number in a core",
			mutate:  func(cfg *MonsteraYaml) { cfg.Cores[0].ReadMethods[1].Number = 1 },
			wantErr: "share method_number 1",
		},
		{
			name:    "duplicate method name across cores",
			mutate:  func(cfg *MonsteraYaml) { cfg.Cores[1].ReadMethods[0].Name = "GetA" },
			wantErr: "unique across all cores",
		},
		{
			name:    "duplicate method name across kinds",
			mutate:  func(cfg *MonsteraYaml) { cfg.Cores[0].UpdateMethods[0].Name = "GetA" },
			wantErr: "unique across all cores",
		},
		{
			name:    "duplicate stub name",
			mutate:  func(cfg *MonsteraYaml) { cfg.Stubs[1].Name = "First" },
			wantErr: "duplicate stub",
		},
		{
			name:    "stub with no cores",
			mutate:  func(cfg *MonsteraYaml) { cfg.Stubs[0].Cores = nil },
			wantErr: "lists no cores",
		},
		{
			name:    "stub references unknown core",
			mutate:  func(cfg *MonsteraYaml) { cfg.Stubs[0].Cores = []string{"Nope"} },
			wantErr: "unknown core",
		},
		{
			name:    "stub lists a core twice",
			mutate:  func(cfg *MonsteraYaml) { cfg.Stubs[0].Cores = []string{"CoreA", "CoreA"} },
			wantErr: "more than once",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validYaml()
			tt.mutate(cfg)
			err := cfg.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestLoadMonsteraYamlRejectsUnknownFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "monstera.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
go_code:
  output_package: github.com/example/app/codegen
  core_types_package: github.com/example/app/corepb
cores:
  - name: CoreA
    read_methods:
      - name: GetA
        method_number: 1
        sharded: true
        allow_read_from_folowers: true
`), 0644))

	_, err := LoadMonsteraYaml(path)
	require.Error(t, err)
	require.Contains(t, err.Error(), "allow_read_from_folowers")
}

func TestLoadMonsteraYamlRejectsMissingGoCode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "monstera.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`
cores:
  - name: CoreA
`), 0644))

	_, err := LoadMonsteraYaml(path)
	require.Error(t, err)
	require.Contains(t, err.Error(), "go_code section is required")
}

func TestLoadMonsteraYamlRejectsEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "monstera.yaml")
	require.NoError(t, os.WriteFile(path, nil, 0644))

	_, err := LoadMonsteraYaml(path)
	require.Error(t, err)
	require.Contains(t, err.Error(), "empty")
}

// TestGenerateStubsSharedDeclarationsEmittedOnce guards against generating
// uncompilable code when several stubs exist and share a core: package-level
// helpers and per-core adapter types must be emitted exactly once per file.
func TestGenerateStubsSharedDeclarationsEmittedOnce(t *testing.T) {
	out, err := GenerateStubs(validYaml())
	require.NoError(t, err)

	require.EqualValues(t, 1, strings.Count(out, "func nilifyIfEmpty"))
	require.EqualValues(t, 1, strings.Count(out, "type coreACoreNonclusteredAdapter struct"))
	require.EqualValues(t, 1, strings.Count(out, "type coreBCoreNonclusteredAdapter struct"))

	// Per-stub declarations are still emitted for every stub.
	require.Contains(t, out, "type FirstMonsteraStub struct")
	require.Contains(t, out, "type SecondMonsteraStub struct")
	require.Contains(t, out, "type FirstNonclusteredStub struct")
	require.Contains(t, out, "type SecondNonclusteredStub struct")
}

func TestGenerateStubsUnknownCore(t *testing.T) {
	cfg := validYaml()
	cfg.Stubs[0].Cores = []string{"Nope"} // bypasses Validate on purpose

	_, err := GenerateStubs(cfg)
	require.Error(t, err)
	require.Contains(t, err.Error(), `unknown core "Nope"`)
}

func TestGenerateCoreApisUnknownCore(t *testing.T) {
	cfg := validYaml()
	cfg.Stubs[0].Cores = []string{"Nope"} // bypasses Validate on purpose

	_, err := GenerateCoreApis(cfg)
	require.Error(t, err)
	require.Contains(t, err.Error(), `unknown core "Nope"`)
}

// TestGeneratedAdapterGuardsNilPayload checks that the generated adapter only
// marshals the method response payload when it is non-nil: a core returning
// only an ApplicationError must not panic the Raft apply path.
func TestGeneratedAdapterGuardsNilPayload(t *testing.T) {
	out, err := GenerateAdapters(validYaml())
	require.NoError(t, err)

	require.NotContains(t, out, "methodRespBytes, err := methodResp.Payload.MarshalBinary()\n\tif")
	require.Contains(t, out, "if methodResp.Payload != nil {")
}

// TestGeneratedNonclusteredStubUsesTypedShardKeys checks that the nonclustered
// stub routes with cluster.ShardKey (plain integer comparisons — every key
// value is valid by construction, matching the clustered path) and that its
// constructor validates shardsPerApp.
func TestGeneratedNonclusteredStubUsesTypedShardKeys(t *testing.T) {
	out, err := GenerateStubs(validYaml())
	require.NoError(t, err)

	require.Contains(t, out, "lowerBound cluster.ShardKey")
	require.Contains(t, out, "shardsPerApp must be a power of 2 between 1 and 2^32")
	require.NotContains(t, out, "invalid shard key length")
}

// TestGeneratedNonclusteredStubUsesBinarySearch checks that shardKey-based
// routing looks up the owning shard via sort.Search over the (sorted,
// contiguous by construction) shard slice, rather than a linear scan.
func TestGeneratedNonclusteredStubUsesBinarySearch(t *testing.T) {
	out, err := GenerateStubs(validYaml())
	require.NoError(t, err)

	require.EqualValues(t, 1, strings.Count(out, "func (s *FirstNonclusteredStub) findCoreAAdapter(shardKey cluster.ShardKey)"))
	require.EqualValues(t, 1, strings.Count(out, "func (s *FirstNonclusteredStub) findCoreBAdapter(shardKey cluster.ShardKey)"))
	require.EqualValues(t, 1, strings.Count(out, "func (s *SecondNonclusteredStub) findCoreAAdapter(shardKey cluster.ShardKey)"))
	require.Contains(t, out, "sort.Search(len(adapters), func(i int) bool {\n\t\treturn adapters[i].lowerBound > shardKey\n\t})")
	require.NotContains(t, out, "shardKey >= adapter.lowerBound && shardKey <= adapter.upperBound")

	// GetA/PutA (CoreA) both call the shared finder instead of scanning.
	require.Contains(t, out, "adapter, err := s.findCoreAAdapter(shardKey)")
	require.Contains(t, out, "adapter, err := s.findCoreBAdapter(shardKey)")
}

// TestGenerateWorkersEmitsAnEnvPerCore checks the per-core worker surface: the
// typed env, the reader and updater, the registration option and the adapter's
// side of ShardWorkerSource. Option names carry the core name, so several cores
// in one package never collide.
func TestGenerateWorkersEmitsAnEnvPerCore(t *testing.T) {
	out, err := GenerateWorkers(validYaml())
	require.NoError(t, err)

	for _, core := range []string{"CoreA", "CoreB"} {
		require.Contains(t, out, "type "+core+"WorkerEnv struct")
		require.Contains(t, out, "type "+core+"ReaderApi interface")
		require.Contains(t, out, "type "+core+"UpdaterApi interface")
		require.Contains(t, out, "func (a *"+core+"CoreAdapter) ShardWorkers() []monstera.ShardWorkerSpec")

		// One env and one registration serve both placements: where a worker runs is
		// an option of the registration, and the registration carries it through.
		require.Contains(t, out, "func With"+core+"ShardWorker(name string, factory "+core+"WorkerFactory, opts ...monstera.WorkerOption)")
		require.Contains(t, out, "monstera.ApplyWorkerOptions(opts...)")
		require.Contains(t, out, "Placement: w.Placement")
		require.Contains(t, out, "ReplicaId: host.ReplicaId()")
		require.NotContains(t, out, core+"ReplicaWorker", "there is no separate surface for workers on every replica")
	}

	// The reader goes through the framework's read path and the validating core;
	// the updater checks bounds for sharded methods only, then proposes.
	require.Contains(t, out, "r.host.ReadLocal(")
	require.Contains(t, out, "NewCoreAValidatingCore(a.coreACore)")
	require.Contains(t, out, "checkShardBounds(methodReq.ShardKey(), u.lowerBound, u.upperBound)")
	require.Contains(t, out, "u.host.Propose(ctx, rpcReqBytes, methodReq.ShardKey(), true)")
	require.Contains(t, out, "u.host.Propose(ctx, rpcReqBytes, 0, false)", "unsharded updates are proposed shard-wide")
}

// TestGeneratedAdaptersAcceptWorkerOptions checks that every adapter constructor
// takes the worker options and carries the registrations.
func TestGeneratedAdaptersAcceptWorkerOptions(t *testing.T) {
	out, err := GenerateAdapters(validYaml())
	require.NoError(t, err)

	require.Contains(t, out, "opts ...CoreAAdapterOption")
	// Fields are aligned by gofmt, so the spacing between name and type varies.
	require.Regexp(t, `\bworkers\s+\[\]CoreAWorkerRegistration`, out)
	require.NotContains(t, out, "replicaWorkers")
	require.Contains(t, out, "for _, opt := range opts {")
}

// TestGeneratedNonclusteredStubHostsWorkers checks that every nonclustered stub
// can start and stop the workers registered in its cores factory, also when
// stubs share cores.
func TestGeneratedNonclusteredStubHostsWorkers(t *testing.T) {
	out, err := GenerateStubs(validYaml())
	require.NoError(t, err)

	for _, stub := range []string{"First", "Second"} {
		require.Contains(t, out, "func (s *"+stub+"NonclusteredStub) Start()")
		require.Contains(t, out, "func (s *"+stub+"NonclusteredStub) Stop()")
	}
	for _, core := range []string{"CoreA", "CoreB"} {
		require.Regexp(t, `\b`+core+`Workers\s+\[\]`+core+`WorkerRegistration`, out)
	}
	require.NotContains(t, out, "ReplicaWorkers")
	// Workers find their replica id there, whatever their placement.
	require.Contains(t, out, "ReplicaId: adapter.id")
}
