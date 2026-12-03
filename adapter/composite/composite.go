// Package composite is the adapter for `implementation: {type: pipeline}`:
// a pipe implemented by a nested pipeline file. Nesting is unbounded in
// principle (the compiler limits depth and rejects cycles across files with
// E_CYCLE — see pipeline.Compile, which compiles the nested plan into
// adapter.Node.Sub). At run time the adapter hands the nested plan to the
// runner through adapter.Host, so nested nodes share the run's cancellation,
// backpressure, report and taps.
package composite

import (
	"context"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
)

// Adapter runs composite pipes in-process.
type Adapter struct{}

// New returns the composite adapter.
func New() *Adapter { return &Adapter{} }

// Name implements adapter.Adapter.
func (*Adapter) Name() string { return "composite" }

// Supports implements adapter.Adapter.
func (*Adapter) Supports(impl *manifest.Implementation) bool {
	return impl.Type == manifest.ImplPipeline
}

// Location implements adapter.Adapter. The composite itself is orchestrated
// in-process; its children report their own locations.
func (*Adapter) Location(*manifest.Implementation) adapter.Location { return adapter.LocalGo }

// Capabilities implements adapter.Adapter.
func (*Adapter) Capabilities() []adapter.Capability {
	return []adapter.Capability{{Adapter: "composite", Type: manifest.ImplPipeline, Location: adapter.LocalGo, Available: true, Detail: "nested pipelines, any depth"}}
}

// Check implements adapter.Adapter.
func (*Adapter) Check(ctx context.Context, n *adapter.Node) error {
	if n.Sub == nil {
		return errs.New(errs.Manifest, "composite pipe %q has no compiled pipeline", n.Manifest.ID)
	}
	return nil
}

// Run implements adapter.Adapter.
func (*Adapter) Run(ctx context.Context, n *adapter.Node, io *adapter.IO) error {
	if io.Host == nil {
		return errs.New(errs.Unsupported, "composite pipes need a runner host")
	}
	return io.Host.RunSub(ctx, n, io)
}
