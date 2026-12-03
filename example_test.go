package openflange_test

import (
	"context"
	"fmt"
	"io"
	"strings"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/runner"
	"github.com/openflange/openflange-go/stream"
)

// Compile a pipeline once, then run it with in-memory inputs and outputs and
// a preview tap on every edge.
func Example() {
	eng := openflange.New()
	ctx := context.Background()
	plan, err := eng.Compile(ctx, "./examples/email/normalize-and-mask-email-branching", openflange.CompileOptions{})
	if err != nil {
		fmt.Println(err)
		return
	}
	masked, normalized, rejected := &stream.Collector{}, &stream.Collector{}, &stream.Collector{}
	preview := runner.NewPreview(1) // keep the first item seen at every output port
	report, err := eng.Run(ctx, plan, runner.Options{
		Inputs: map[string]stream.Reader{
			"email": stream.NewDecoder(stream.MediaNDJSON, strings.NewReader("\"Alice@Example.COM\"\n\"nope\"\n")),
		},
		Outputs: map[string]stream.Writer{"masked": masked, "normalized": normalized, "rejected": rejected},
		Tap:     preview,
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(report.State, masked.Strings(), normalized.Strings())
	fmt.Println("rejected:", rejected.Strings())
	fmt.Println("preview:", preview.Items(runner.TapPoint{Node: "lowercase", Port: "text"}))
	// Output:
	// completed ["a***e@example.com"] ["alice@example.com" "nope"]
	// rejected: [{"value":"nope","reason":"expected exactly one @"}]
	// preview: ["alice@example.com"]
}

// Register a pipe implemented in Go. Its manifest is ordinary OPENFLANGE.md
// content; the name must start with "builtin:" (or "std:").
func ExampleEngine_registerBuiltin() {
	const doc = `---
spec: openflange.org/pipe/v0.1
id: reverse
version: 0.1.0
inputs:
  in: {kind: values}
outputs:
  out: {kind: values}
implementation: {type: builtin, name: "builtin:example/reverse"}
---
# Reverse

Implements the [OpenFlange](https://openflange.org/) specification.
`
	m, err := manifest.Parse([]byte(doc), manifest.ParseOptions{})
	if err != nil {
		fmt.Println(err)
		return
	}
	eng := openflange.New()
	err = eng.Registry.RegisterBuiltin(&adapter.Builtin{
		Name:     "builtin:example/reverse",
		Manifest: m,
		Run: func(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
			in, out := nio.In("in"), nio.Out("out")
			for {
				batch, err := in.Read(ctx)
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				items := make([]stream.Item, 0, batch.Len())
				for _, it := range batch.All() {
					v, err := it.Value()
					if err != nil {
						return err
					}
					s, _ := v.(string)
					r := []rune(s)
					for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
						r[i], r[j] = r[j], r[i]
					}
					items = append(items, stream.String(string(r)))
				}
				if err := out.Write(ctx, stream.BatchOf(items...)); err != nil {
					return err
				}
			}
		},
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	ctx := context.Background()
	plan, err := eng.Compile(ctx, "builtin:example/reverse", openflange.CompileOptions{})
	if err != nil {
		fmt.Println(err)
		return
	}
	out := &stream.Collector{}
	if _, err := eng.Run(ctx, plan, runner.Options{
		Inputs:  map[string]stream.Reader{"in": stream.FromItems(stream.String("flange"))},
		Outputs: map[string]stream.Writer{"out": out},
	}); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(out.Strings())
	// Output: ["egnalf"]
}

// Use a function-like pipe as a scalar function: compiled once, called many
// times.
func ExampleEngine_NewFunc() {
	eng := openflange.New()
	m, err := manifest.Load("./examples/email/pipes/lowercase", manifest.LoadOptions{})
	if err != nil {
		fmt.Println(err)
		return
	}
	lower, err := eng.NewFunc(context.Background(), m, nil)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer lower.Close()
	for _, s := range []string{"Alice@Example.COM", "BOB"} {
		out, err := lower.Call(context.Background(), stream.String(s))
		fmt.Println(out, err)
	}
	// Output:
	// "alice@example.com" <nil>
	// "bob" <nil>
}
