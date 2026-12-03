package pipeline_test

import (
	"strings"
	"testing"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/stream"
)

func TestParseSource(t *testing.T) {
	ok := map[string][2]string{
		"inputs.email":           {"", "email"},
		"lowercase.outputs.text": {"lowercase", "text"},
		"a-1.outputs.out_2":      {"a-1", "out_2"},
	}
	for s, want := range ok {
		src, err := pipeline.ParseSource(s)
		if err != nil || src.Node != want[0] || src.Port != want[1] || src.Raw != s {
			t.Errorf("ParseSource(%q) = %+v, %v", s, src, err)
		}
	}
	bad := map[string]errs.Code{
		"mask.inputs.email": errs.Direction,
		"outputs.masked":    errs.Direction,
		"lowercase.text":    errs.Ref,
		"":                  errs.Ref,
		"inputs":            errs.Ref,
		"a.outputs":         errs.Ref,
		"a.outputs.b.c":     errs.Ref,
		"inputs.9x":         errs.Ref,
		"a.outputs.":        errs.Ref,
	}
	for s, code := range bad {
		_, err := pipeline.ParseSource(s)
		if err == nil || err.Code != code {
			t.Errorf("ParseSource(%q): want %s, got %v", s, code, err)
		} else if err.Hint == "" {
			t.Errorf("ParseSource(%q): no hint", s)
		}
	}
	if _, err := pipeline.ParseSource("lowercase.text"); !strings.Contains(err.Hint, "lowercase.outputs.text") {
		t.Errorf("hint = %q", err.Hint)
	}
}

func TestValidNodeID(t *testing.T) {
	for _, id := range []string{"a", "lowercase", "mask-1", "a_b", "x9"} {
		if !pipeline.ValidNodeID(id) {
			t.Errorf("%q should be valid", id)
		}
	}
	for _, id := range append([]string{"", "Upper", "9a", "a.b", "a b", strings.Repeat("a", 65)}, pipeline.ReservedNodeIDs...) {
		if pipeline.ValidNodeID(id) {
			t.Errorf("%q should be invalid", id)
		}
	}
}

func TestParseFile(t *testing.T) {
	f, err := pipeline.Parse([]byte(`spec: openflange.org/pipeline/v0.1
parameters:
  keep: {type: integer, default: 1}
nodes:
  a:
    pipe: ./a
    inputs:
      text: inputs.email
      many: {from: [inputs.x, b.outputs.out]}
    outputs:
      stats: {enabled: false}
      junk: {discard: true}
    parameters:
      lit: [1, 2]
      p: {$param: keep}
      e: {$env: HOME}
      x: {$expr: "1 + 1"}
      obj: {a: 1, b: 2}
    secrets:
      TOKEN: {$secret: TEAM_TOKEN}
    grants: {subprocess: true, network: ["example.com:443"]}
  b:
    pipe: std:map
outputs:
  out: {from: a.outputs.text}
  short: a.outputs.text
x-tool: {anything: true}
`), "pipeline.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Nodes) != 2 || f.Nodes[0].ID != "a" || f.Nodes[1].ID != "b" {
		t.Fatalf("nodes = %+v", f.Nodes)
	}
	a := f.Nodes[0]
	if a.Inputs["text"][0].Port != "email" || len(a.Inputs["many"]) != 2 || a.Inputs["many"][1].Node != "b" {
		t.Errorf("inputs = %+v", a.Inputs)
	}
	if strings.Join(a.InputOrder, ",") != "text,many" {
		t.Errorf("input order = %v", a.InputOrder)
	}
	if a.Parameters["p"].Kind != pipeline.BindParam || a.Parameters["p"].Name != "keep" ||
		a.Parameters["e"].Kind != pipeline.BindEnv || a.Parameters["x"].Kind != pipeline.BindExpr ||
		a.Parameters["lit"].Kind != pipeline.BindLiteral || a.Parameters["obj"].Kind != pipeline.BindLiteral {
		t.Errorf("parameters = %+v", a.Parameters)
	}
	if a.Secrets["TOKEN"] != "TEAM_TOKEN" || !a.Grants.Subprocess || len(a.Grants.Network) != 1 {
		t.Errorf("secrets/grants = %v %+v", a.Secrets, a.Grants)
	}
	if len(f.Outputs) != 2 || f.Outputs[1].Name != "short" || f.Outputs[1].From.Node != "a" {
		t.Errorf("outputs = %+v", f.Outputs)
	}
	if f.Parameters["keep"] == nil {
		t.Error("top-level parameters not parsed")
	}
}

func TestParseFileErrors(t *testing.T) {
	head := "spec: openflange.org/pipeline/v0.1\n"
	cases := map[string]struct {
		src  string
		code errs.Code
	}{
		"not yaml":            {"{{{", errs.Manifest},
		"anchor":              {head + "nodes:\n  a: &x {pipe: ./a}\n  b: *x\n", errs.Manifest},
		"duplicate key":       {head + "nodes:\n  a: {pipe: ./a}\n  a: {pipe: ./a}\n", errs.Duplicate},
		"unknown top key":     {head + "nodes:\n  a: {pipe: ./a}\nstages: []\n", errs.Manifest},
		"layout":              {head + "nodes:\n  a: {pipe: ./a}\nlayout: {}\n", errs.Manifest},
		"connections":         {head + "nodes:\n  a: {pipe: ./a}\nconnections: []\n", errs.Manifest},
		"wrong spec":          {"spec: openflange.org/pipeline/v9\nnodes:\n  a: {pipe: ./a}\n", errs.Manifest},
		"no nodes":            {head + "nodes: {}\n", errs.Manifest},
		"missing nodes":       {head + "outputs: {}\n", errs.Manifest},
		"node without pipe":   {head + "nodes:\n  a: {inputs: {x: inputs.y}}\n", errs.Manifest},
		"bad node id":         {head + "nodes:\n  Bad: {pipe: ./a}\n", errs.Manifest},
		"reserved id":         {head + "nodes:\n  outputs: {pipe: ./a}\n", errs.Reserved},
		"unknown node key":    {head + "nodes:\n  a: {pipe: ./a, input: {}}\n", errs.Manifest},
		"malformed source":    {head + "nodes:\n  a: {pipe: ./a, inputs: {x: {from: nonsense}}}\n", errs.Ref},
		"source direction":    {head + "nodes:\n  a: {pipe: ./a, inputs: {x: {from: b.inputs.y}}}\n", errs.Direction},
		"two-key binding":     {head + "nodes:\n  a: {pipe: ./a, parameters: {p: {$param: a, $env: B}}}\n", errs.Manifest},
		"unknown binding":     {head + "nodes:\n  a: {pipe: ./a, parameters: {p: {$file: a}}}\n", errs.Manifest},
		"secret as parameter": {head + "nodes:\n  a: {pipe: ./a, parameters: {p: {$secret: A}}}\n", errs.Manifest},
		"multi document":      {head + "nodes:\n  a: {pipe: ./a}\n---\nnodes: {}\n", errs.Manifest},
	}
	for name, c := range cases {
		_, err := pipeline.Parse([]byte(c.src), "p.yaml")
		l := errs.Flatten(err, errs.Manifest)
		if !l.Has(c.code) {
			t.Errorf("%s: want %s, got %v", name, c.code, l)
			continue
		}
		for _, e := range l {
			if e.File != "p.yaml" {
				t.Errorf("%s: error without file: %+v", name, e)
			}
		}
	}
	// "nodes.a" errors carry positions
	_, err := pipeline.Parse([]byte(head+"nodes:\n  a: {pipe: ./a, input: {}}\n"), "p.yaml")
	if l := errs.Flatten(err, errs.Manifest); len(l) == 0 || l[0].Line != 3 || !strings.Contains(l[0].Hint, "inputs") {
		t.Errorf("want line 3 and a did-you-mean hint, got %+v", l)
	}
}

func port(kind stream.Kind, def any, media ...string) *manifest.Port {
	p := &manifest.Port{Name: "p", Kind: kind, Required: true, MediaTypes: media}
	if def != nil {
		p.Schema = &manifest.Schema{Format: "json-schema", Definition: def}
	}
	return p
}

func TestCheckEdge(t *testing.T) {
	str := map[string]any{"type": "string"}
	integer := map[string]any{"type": "integer"}
	number := map[string]any{"type": "number"}
	cases := []struct {
		name     string
		p, c     *manifest.Port
		err      errs.Code
		warn     bool
		media    string
		wantConv string
	}{
		{"same untyped", port(stream.Records, nil), port(stream.Records, nil), "", false, stream.MediaNDJSON, ""},
		{"records into values", port(stream.Records, nil), port(stream.Values, nil), "", false, stream.MediaNDJSON, ""},
		{"values into records", port(stream.Values, str), port(stream.Records, str), "", false, stream.MediaNDJSON, ""},
		{"untyped producer", port(stream.Records, nil), port(stream.Records, str), "", false, stream.MediaNDJSON, ""},
		{"disjoint types", port(stream.Values, integer), port(stream.Values, str), errs.Schema, false, "", ""},
		{"integer satisfies number", port(stream.Values, integer), port(stream.Values, number), "", true, stream.MediaNDJSON, ""},
		{"uncertain", port(stream.Records, map[string]any{"type": "object", "properties": map[string]any{"a": str}}),
			port(stream.Records, map[string]any{"type": "object", "required": []any{"b"}}), "", true, stream.MediaNDJSON, ""},
		{"text into records", port(stream.Text, nil), port(stream.Records, nil), errs.Schema, false, "", ""},
		{"records into windows", port(stream.Records, nil), port(stream.Windows, nil), errs.Schema, false, "", ""},
		{"windows into records", port(stream.Windows, nil), port(stream.Records, nil), errs.Schema, false, "", ""},
		{"jsonl alias", port(stream.Records, nil, "application/jsonl"), port(stream.Records, nil), "", false, stream.MediaNDJSON, stream.ConvJSONLAlias},
		{"no common media", port(stream.Text, nil, "text/csv"), port(stream.Text, nil, "text/plain"), errs.Media, false, "", ""},
		{"consumer preference", port(stream.Text, nil, "text/plain", "text/csv"), port(stream.Text, nil, "text/csv", "text/plain"), "", false, "text/csv", ""},
	}
	for _, c := range cases {
		r := pipeline.CheckEdge(c.p, c.c)
		switch {
		case c.err != "" && (r.Err == nil || r.Err.Code != c.err):
			t.Errorf("%s: want %s, got %+v", c.name, c.err, r)
		case c.err == "" && r.Err != nil:
			t.Errorf("%s: unexpected error %v", c.name, r.Err)
		case c.err == "":
			if (r.Warn != nil) != c.warn {
				t.Errorf("%s: warn = %v, want %v", c.name, r.Warn, c.warn)
			}
			if r.Warn != nil && (r.Warn.Code != errs.WarnSchema || !r.Warn.IsWarning()) {
				t.Errorf("%s: warning code = %s", c.name, r.Warn.Code)
			}
			if r.MediaType != c.media {
				t.Errorf("%s: media = %q, want %q", c.name, r.MediaType, c.media)
			}
			if c.wantConv != "" && r.Conversion != c.wantConv {
				t.Errorf("%s: conversion = %q", c.name, r.Conversion)
			}
		}
	}
}

func TestSchemaCompat(t *testing.T) {
	js := func(def any) *manifest.Schema { return &manifest.Schema{Format: "json-schema", Definition: def} }
	arrow := func(fields ...[2]string) *manifest.Schema {
		var fs []any
		for _, f := range fields {
			fs = append(fs, map[string]any{"name": f[0], "type": f[1]})
		}
		return &manifest.Schema{Format: "arrow", Definition: map[string]any{"fields": fs}}
	}
	obj := map[string]any{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "string"}}}
	cases := []struct {
		name            string
		p, c            *manifest.Schema
		incompat, uncer bool
	}{
		{"nil both", nil, nil, false, false},
		{"nil consumer", js(obj), nil, false, false},
		{"equal", js(obj), js(obj), false, false},
		{"type union overlaps", js(map[string]any{"type": []any{"string", "null"}}), js(map[string]any{"type": "string"}), false, true},
		{"type union disjoint", js(map[string]any{"type": []any{"string", "null"}}), js(map[string]any{"type": "integer"}), true, false},
		{"no type keyword", js(map[string]any{"minimum": 1}), js(map[string]any{"type": "integer"}), false, true},
		{"different formats", js(obj), arrow([2]string{"a", "utf8"}), false, true},
		{"arrow equal", arrow([2]string{"a", "utf8"}, [2]string{"b", "int64"}), arrow([2]string{"a", "utf8"}, [2]string{"b", "int64"}), false, false},
		{"arrow type clash", arrow([2]string{"a", "utf8"}), arrow([2]string{"a", "int64"}), true, false},
		{"arrow different fields", arrow([2]string{"a", "utf8"}), arrow([2]string{"b", "int64"}), false, true},
	}
	for _, c := range cases {
		inc, unc := pipeline.SchemaCompat(c.p, c.c)
		if (inc != "") != c.incompat || (unc != "") != c.uncer {
			t.Errorf("%s: incompatible=%q uncertain=%q", c.name, inc, unc)
		}
	}
}

func TestSplitVersionAndLocalRef(t *testing.T) {
	if n, r := pipeline.SplitVersion("filter@^0.1"); n != "filter" || r != "^0.1" {
		t.Errorf("SplitVersion = %q %q", n, r)
	}
	if n, r := pipeline.SplitVersion("filter"); n != "filter" || r != "" {
		t.Errorf("SplitVersion = %q %q", n, r)
	}
	for ref, want := range map[string]bool{"./a": true, "../a": true, "/abs/a": true, ".": true, "std:map": false, "npm:x": false, "acme/pipe": false} {
		if pipeline.IsLocalRef(ref) != want {
			t.Errorf("IsLocalRef(%q) != %v", ref, want)
		}
	}
}
