//go:build openflange_noarrow

package std

import (
	"context"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
)

// ArrowAvailable reports whether std:ndjson-to-arrow / std:arrow-to-ndjson
// are implemented in this build.
const ArrowAvailable = false

func init() {
	const why = "built without Arrow support (build tag openflange_noarrow)"
	run := func(ctx context.Context, n *adapter.Node, io *adapter.IO) error {
		return errs.New(errs.Unsupported, "%s is not available: %s", n.Manifest.Implementation.Name, why)
	}
	register("ndjson-to-arrow", &pipe{run: run, unavailable: why})
	register("arrow-to-ndjson", &pipe{run: run, unavailable: why})
}
