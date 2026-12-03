// Package openflange wires the OpenFlange reference implementation together:
// an Engine owns an adapter registry preloaded with the standard library and
// the default adapters (Starlark, executable, composite, HTTP Pipe Protocol
// client), compiles pipes and pipelines into plans and runs them.
//
//	eng := openflange.New()
//	plan, err := eng.Compile(ctx, "./examples/email/normalize-and-mask-email", openflange.CompileOptions{})
//	out := &stream.Collector{}
//	rep, err := eng.Run(ctx, plan, runner.Options{
//	    Inputs:  map[string]stream.Reader{"email": stream.FromItems(stream.String("Alice@Example.COM"))},
//	    Outputs: map[string]stream.Writer{"email": out},
//	})
//
// Applications embed the engine and extend it through Engine.Registry: see
// adapter.Registry.RegisterBuiltin and adapter.Registry.Register.
package openflange

import (
	"context"
	"regexp"
	"runtime/debug"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/composite"
	"github.com/openflange/openflange-go/adapter/exec"
	"github.com/openflange/openflange-go/adapter/httppipe"
	"github.com/openflange/openflange-go/adapter/starlark"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/std"
)

// BaseVersion is the version of this implementation as written in the
// source: the release the code is prepared for.
const BaseVersion = "0.0.1"

// Version is the version of this implementation: the module version from
// the build information when the binary or the importing program was built
// from a tagged release (`go install …/cmd/openflange@v0.0.1` reports
// "0.0.1"), otherwise BaseVersion. Development builds — pseudo-versions,
// "(devel)", modified working trees — report BaseVersion.
var Version = buildVersion()

const modulePath = "github.com/openflange/openflange-go"

// releaseVersion matches a tagged module version: vMAJOR.MINOR.PATCH with an
// optional pre-release, but not a pseudo-version (…-yyyymmddhhmmss-abcdef123456)
// and not a +dirty or other build suffix.
var releaseVersion = regexp.MustCompile(`^v(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)$`)
var pseudoVersion = regexp.MustCompile(`\d{14}-[0-9a-f]{12}$`)

func buildVersion() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return BaseVersion
	}
	return versionFrom(bi)
}

func versionFrom(bi *debug.BuildInfo) string {
	mod := &bi.Main
	if mod.Path != modulePath {
		mod = nil
		for _, d := range bi.Deps {
			if d.Path == modulePath {
				mod = d
				if d.Replace != nil {
					mod = nil // a replaced module is not the release it names
				}
				break
			}
		}
	}
	if mod == nil {
		return BaseVersion
	}
	if m := releaseVersion.FindStringSubmatch(mod.Version); m != nil && !pseudoVersion.MatchString(mod.Version) {
		return m[1]
	}
	return BaseVersion
}

// Engine is a configured OpenFlange runner.
type Engine struct {
	// Registry holds adapters and builtin pipes; register extensions here.
	Registry *adapter.Registry
	// Resolver resolves pipe references. The default handles local paths,
	// std: and builtin:; assign a resolve.Resolver for npm:, git:, registry
	// references and lockfile enforcement.
	Resolver pipeline.Resolver
}

// New returns an Engine with the standard library and the default adapters.
func New() *Engine {
	reg := adapter.NewRegistry()
	if err := std.Register(reg); err != nil {
		panic(err) // embedded manifests are verified by tests
	}
	reg.Register(starlark.New())
	reg.Register(exec.New())
	reg.Register(composite.New())
	reg.Register(httppipe.New())
	reg.SetFeature(manifest.FeatureBatch, true) // batch mode: Starlark scripts and executables (lines and file delivery)
	reg.SetFeature("multi-port", true)          // additional ports of executables over loopback HTTP
	reg.SetFeature("http-client", true)         // `type: http` pipes and https:// pipe references
	reg.SetFeature("http-server", true)         // package httpserver / `openflange serve`
	return &Engine{Registry: reg, Resolver: &pipeline.BasicResolver{Registry: reg}}
}

// CompileOptions are the per-compilation settings of an Engine.
type CompileOptions struct {
	// Params are the target's parameter values.
	Params map[string]any
	// Grants are run-wide permission grants; Trusted grants everything
	// declared (not sandbox-enforced).
	Grants  manifest.Permissions
	Trusted bool
	// DisabledOutputs / DisconnectedInputs name optional external ports to
	// leave unconnected.
	DisabledOutputs    []string
	DisconnectedInputs []string
	// ValidateOnly tolerates unavailable secrets.
	ValidateOnly bool
	// PortsOnly compiles only to learn the external ports (see
	// pipeline.Options.PortsOnly); the plan must not be run.
	PortsOnly bool
	// CoerceParams parses string parameter values as the CLI does.
	CoerceParams bool
	// BaseDir resolves relative path parameters of a directly-run pipe.
	BaseDir string
	// AssumeTargetGrants validates a pipe as if its consumer granted exactly
	// what the pipe itself declares (used by `openflange validate <pipe>`).
	AssumeTargetGrants bool
	// Batch holds consumer-side batch settings for a pipe target (the
	// equivalent of a node's `batch` in a pipeline file): tighten only.
	Batch *manifest.BatchOverride
	// NodeBatch holds batch settings addressed to nodes by path (the
	// command line's `--batch <node>=…`): applied after the node's own
	// `batch`, tighten only.
	NodeBatch map[string]*manifest.BatchOverride
	// Env and Secrets override the environment / secret providers.
	Env     func(string) (string, bool)
	Secrets func(string) (string, bool)
}

func (e *Engine) options(o CompileOptions) pipeline.Options {
	return pipeline.Options{Registry: e.Registry, Resolver: e.Resolver, Params: o.Params, Grants: o.Grants, Trusted: o.Trusted,
		DisabledOutputs: o.DisabledOutputs, DisconnectedInputs: o.DisconnectedInputs, ValidateOnly: o.ValidateOnly, PortsOnly: o.PortsOnly, AssumeTargetGrants: o.AssumeTargetGrants, CoerceParams: o.CoerceParams, BaseDir: o.BaseDir,
		Env: o.Env, Secrets: o.Secrets, EvalExpr: EvalExpr, Batch: o.Batch, NodeBatch: o.NodeBatch}
}

// EvalExpr evaluates a `$expr` parameter binding: a Starlark expression over
// `params`.
func EvalExpr(ctx context.Context, expr string, params map[string]any) (any, error) {
	return starlark.EvalExpr(ctx, expr, map[string]any{"params": params})
}

// Compile validates and compiles a pipe, pipeline file, directory or
// reference into an execution plan. Errors are an errs.List.
func (e *Engine) Compile(ctx context.Context, target string, o CompileOptions) (*pipeline.Plan, error) {
	return pipeline.Compile(ctx, target, e.options(o))
}

// CompileManifest compiles an already loaded manifest.
func (e *Engine) CompileManifest(ctx context.Context, m *manifest.Manifest, o CompileOptions) (*pipeline.Plan, error) {
	return pipeline.CompileManifest(ctx, m, e.options(o))
}

// Run executes a plan (see runner.Run).
func (e *Engine) Run(ctx context.Context, plan *pipeline.Plan, o runner.Options) (*runner.Report, error) {
	return runner.Run(ctx, plan, o)
}

// NewFunc prepares a function-like pipe for scalar calls (see runner.NewFunc).
func (e *Engine) NewFunc(ctx context.Context, m *manifest.Manifest, params map[string]any) (*runner.Func, error) {
	return runner.NewFunc(ctx, m, params, runner.FuncOptions{Registry: e.Registry, Resolver: e.Resolver, EvalExpr: EvalExpr})
}

// Capabilities reports what this engine can run.
func (e *Engine) Capabilities() adapter.Capabilities { return e.Registry.Capabilities() }
