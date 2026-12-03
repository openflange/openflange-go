package manifest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/openflange/openflange-go/errs"
)

const attribution = "\nImplements the [OpenFlange](https://openflange.org/) specification.\n"

const baseFront = `spec: openflange.org/pipe/v0.1
id: lowercase
version: 0.1.0
title: Lowercase
description: Lower-cases strings.
license: Apache-2.0
keywords: [text, case]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
inputs:
  text:
    schema: {format: json-schema, definition: {type: string}}
outputs:
  text:
    schema: {format: json-schema, definition: {type: string}}
implementation:
  type: expression
  language: starlark
  expression: text.lower()
`

func doc(front string) []byte { return []byte("---\n" + front + "---\n# Title\n" + attribution) }

func parse(t *testing.T, front string) (*Manifest, error) {
	t.Helper()
	return Parse(doc(front), ParseOptions{File: "OPENFLANGE.md"})
}

func codes(err error) []string {
	var out []string
	for _, c := range errs.Flatten(err, errs.Manifest).Codes() {
		out = append(out, string(c))
	}
	return out
}

func TestParseValid(t *testing.T) {
	m, err := parse(t, baseFront)
	if err != nil {
		t.Fatal(err)
	}
	if m.Spec != Spec || m.ID != "lowercase" || m.Version != "0.1.0" || m.Title != "Lowercase" || m.License != "Apache-2.0" ||
		m.Maturity != "experimental" || !m.Deterministic || m.Cardinality != CardinalityOneToOne {
		t.Errorf("fields: %+v", m)
	}
	if !reflect.DeepEqual(m.Keywords, []string{"text", "case"}) {
		t.Errorf("keywords %v", m.Keywords)
	}
	in := m.Inputs["text"]
	if in == nil || in.Name != "text" || in.Kind != "values" || !in.Required || in.Variadic || in.Schema == nil || in.Schema.Format != "json-schema" {
		t.Errorf("input defaults: %+v", in)
	}
	if got := in.Media(); len(got) != 1 || got[0] != "application/x-ndjson" {
		t.Errorf("Media default: %v", got)
	}
	if m.Implementation.Type != ImplExpression || m.Implementation.Language != "starlark" || m.Implementation.Expression != "text.lower()" {
		t.Errorf("implementation: %+v", m.Implementation)
	}
	if m.PipeKind() != KindPipe || !m.OneToOne() || !m.IsFunctionLike() {
		t.Errorf("kind %s one-to-one %v function-like %v", m.PipeKind(), m.OneToOne(), m.IsFunctionLike())
	}
	if !strings.Contains(m.Body, "# Title") || len(m.Raw) == 0 {
		t.Error("body / raw not kept")
	}
	def, err := m.Definition()
	if err != nil || def["id"] != "lowercase" {
		t.Fatalf("Definition: %v %v", def, err)
	}
	back, err := FromDefinition(def, "remote")
	if err != nil || back.ID != m.ID || back.Implementation.Expression != m.Implementation.Expression || back.Inputs["text"].Kind != "values" {
		t.Errorf("FromDefinition round trip: %+v %v", back, err)
	}
	b, _ := json.Marshal(m)
	if strings.Contains(string(b), "Body") || strings.Contains(string(b), "Raw") || !strings.Contains(string(b), `"implementation"`) {
		t.Errorf("JSON form: %s", b)
	}
}

func TestParseOrderAndPorts(t *testing.T) {
	front := `spec: openflange.org/pipe/v0.1
id: multi
version: 1.2.3-rc.1+build.5
inputs:
  zeta: {kind: values}
  alpha: {kind: records, required: false, description: side input}
  many: {variadic: true}
outputs:
  out: {kind: text, mediaTypes: ["text/csv", "text/plain"]}
  rejected: {required: false}
parameters:
  zz: {type: integer, default: 3, minimum: 0, maximum: 9}
  aa: {type: string, required: true, enum: [x, y]}
implementation:
  type: executable
  command: ["./run.sh", "--flag"]
  stdin: zeta
  stdout: out
  env: {MODE: fast}
permissions:
  subprocess: true
  network: ["api.example.com:443"]
  filesystem: {read: ["./data"], write: []}
  environment: [HOME]
  secrets: [API_KEY]
  remoteData: [api.example.com]
x-vendor: {anything: goes}
`
	m, err := parse(t, front)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(m.InputOrder, []string{"zeta", "alpha", "many"}) || !reflect.DeepEqual(m.OutputOrder, []string{"out", "rejected"}) ||
		!reflect.DeepEqual(m.ParameterOrder, []string{"zz", "aa"}) {
		t.Errorf("declaration order must be kept: %v %v %v", m.InputOrder, m.OutputOrder, m.ParameterOrder)
	}
	if m.Inputs["many"].Kind != "records" || m.Outputs["rejected"].Kind != "records" {
		t.Errorf("an untyped port defaults to kind records: %+v", m.Inputs["many"])
	}
	if m.Inputs["alpha"].Required || !m.Inputs["many"].Variadic || m.Inputs["zeta"].Kind != "values" || m.Outputs["rejected"].Required {
		t.Errorf("port flags: %+v", m.Inputs)
	}
	if got := m.Outputs["out"].Media(); len(got) != 2 || got[0] != "text/csv" {
		t.Errorf("declared media types: %v", got)
	}
	p := m.Permissions
	if !p.Subprocess || p.Network[0] != "api.example.com:443" || p.Filesystem.Read[0] != "./data" || p.Environment[0] != "HOME" || p.Secrets[0] != "API_KEY" || p.RemoteData[0] != "api.example.com" {
		t.Errorf("permissions: %+v", p)
	}
	if m.Extensions["x-vendor"] == nil {
		t.Errorf("x- extensions must be kept: %v", m.Extensions)
	}
	if m.OneToOne() || m.IsFunctionLike() {
		t.Error("an executable without declared cardinality is neither one-to-one nor function-like")
	}
	zz := m.Parameters["zz"]
	if !zz.HasDefault || zz.Default != int64(3) || *zz.Minimum != 0 || *zz.Maximum != 9 || zz.Required {
		t.Errorf("parameter: %+v", zz)
	}
	if !m.Parameters["aa"].Required || len(m.Parameters["aa"].Enum) != 2 {
		t.Errorf("parameter aa: %+v", m.Parameters["aa"])
	}
}

func TestSourceSinkKinds(t *testing.T) {
	src, err := parse(t, "spec: openflange.org/pipe/v0.1\nid: s\nversion: 0.1.0\noutputs:\n  out: {}\nimplementation: {type: builtin, name: \"std:stdin\"}\n")
	if err != nil || src.PipeKind() != KindSource {
		t.Errorf("source: %v %v", src, err)
	}
	sink, err := parse(t, "spec: openflange.org/pipe/v0.1\nid: s\nversion: 0.1.0\ninputs:\n  in: {}\nimplementation: {type: builtin, name: \"std:discard\"}\n")
	if err != nil || sink.PipeKind() != KindSink {
		t.Errorf("sink: %v %v", sink, err)
	}
}

func replace(old, new string) func(string) string {
	return func(s string) string {
		if !strings.Contains(s, old) {
			panic("test setup: " + old + " not in manifest")
		}
		return strings.Replace(s, old, new, 1)
	}
}

func TestParseInvalid(t *testing.T) {
	cases := map[string]struct {
		edit func(string) string
		want string
	}{
		"missing spec":           {replace("spec: openflange.org/pipe/v0.1\n", ""), "E_MANIFEST"},
		"wrong spec":             {replace("openflange.org/pipe/v0.1", "openflange.org/pipe/v9.9"), "E_MANIFEST"},
		"pipeline spec":          {replace("openflange.org/pipe/v0.1", "openflange.org/pipeline/v0.1"), "E_MANIFEST"},
		"missing id":             {replace("id: lowercase\n", ""), "E_MANIFEST"},
		"uppercase id":           {replace("id: lowercase", "id: Lowercase"), "E_MANIFEST"},
		"underscore id":          {replace("id: lowercase", "id: lower_case"), "E_MANIFEST"},
		"long id":                {replace("id: lowercase", "id: "+strings.Repeat("a", 65)), "E_MANIFEST"},
		"missing version":        {replace("version: 0.1.0\n", ""), "E_MANIFEST"},
		"bad semver":             {replace("version: 0.1.0", "version: \"1.0\""), "E_MANIFEST"},
		"leading v":              {replace("version: 0.1.0", "version: v1.0.0"), "E_MANIFEST"},
		"numeric version":        {replace("version: 0.1.0", "version: 1.0"), "E_MANIFEST"},
		"bad maturity":           {replace("maturity: experimental", "maturity: bleeding"), "E_MANIFEST"},
		"bad scope":              {replace("scope: record", "scope: galaxy"), "E_MANIFEST"},
		"bad cardinality":        {replace("cardinality: one-to-one", "cardinality: many"), "E_MANIFEST"},
		"deterministic not bool": {replace("deterministic: true", "deterministic: yes"), "E_MANIFEST"},
		"unknown top-level key":  {replace("title: Lowercase", "titel: Lowercase"), "E_MANIFEST"},
		"keywords not a list":    {replace("keywords: [text, case]", "keywords: text"), "E_MANIFEST"},
		"bad port kind":          {replace("inputs:\n  text:\n", "inputs:\n  text:\n    kind: rows\n"), "E_MANIFEST"},
		"bad port name":          {replace("inputs:\n  text:", "inputs:\n  1text:"), "E_MANIFEST"},
		"unknown port key":       {replace("inputs:\n  text:\n", "inputs:\n  text:\n    kindd: records\n"), "E_MANIFEST"},
		"variadic output":        {replace("outputs:\n  text:\n", "outputs:\n  text:\n    variadic: true\n"), "E_MANIFEST"},
		"schema bad format":      {replace("{format: json-schema, definition: {type: string}}\noutputs", "{format: xsd, definition: {}}\noutputs"), "E_MANIFEST"},
		"schema def and path":    {replace("{format: json-schema, definition: {type: string}}\noutputs", "{format: json-schema, definition: {}, path: s.json}\noutputs"), "E_MANIFEST"},
		"schema neither":         {replace("{format: json-schema, definition: {type: string}}\noutputs", "{format: json-schema}\noutputs"), "E_MANIFEST"},
		"missing implementation": {func(s string) string { return s[:strings.Index(s, "implementation:")] }, "E_MANIFEST"},
		"unknown impl type":      {replace("type: expression", "type: quantum"), "E_UNSUPPORTED"},
		"wasm impl":              {replace("type: expression", "type: wasm"), "E_UNSUPPORTED"},
		"expression missing":     {replace("  expression: text.lower()\n", ""), "E_MANIFEST"},
		"no ports": {func(s string) string {
			return s[:strings.Index(s, "inputs:")] + s[strings.Index(s, "implementation:"):]
		}, "E_MANIFEST"},
		"duplicate key":          {replace("title: Lowercase", "title: Lowercase\ntitle: Again"), "E_DUPLICATE"},
		"duplicate nested key":   {replace("inputs:\n  text:\n", "inputs:\n  text: {}\n  text:\n"), "E_DUPLICATE"},
		"anchor":                 {replace("title: Lowercase", "title: &t Lowercase"), "E_MANIFEST"},
		"custom tag":             {replace("title: Lowercase", "title: !!python/name:os.system x"), "E_MANIFEST"},
		"bad permissions key":    {func(s string) string { return s + "permissions: {teleport: true}\n" }, "E_MANIFEST"},
		"one-to-one two outputs": {replace("outputs:\n", "outputs:\n  other: {}\n"), "E_MANIFEST"},
		"param missing type":     {func(s string) string { return s + "parameters:\n  p: {default: 1}\n" }, "E_MANIFEST"},
		"param bad type":         {func(s string) string { return s + "parameters:\n  p: {type: date}\n" }, "E_MANIFEST"},
		"param default wrong":    {func(s string) string { return s + "parameters:\n  p: {type: integer, default: abc}\n" }, "E_MANIFEST"},
		"param default oob":      {func(s string) string { return s + "parameters:\n  p: {type: integer, default: 9, maximum: 3}\n" }, "E_MANIFEST"},
		"param min above max":    {func(s string) string { return s + "parameters:\n  p: {type: integer, minimum: 5, maximum: 3}\n" }, "E_MANIFEST"},
		"param empty enum":       {func(s string) string { return s + "parameters:\n  p: {type: string, enum: []}\n" }, "E_MANIFEST"},
		"param minLength > max":  {func(s string) string { return s + "parameters:\n  p: {type: string, minLength: 3, maxLength: 1}\n" }, "E_MANIFEST"},
		"param minLength on int": {func(s string) string { return s + "parameters:\n  p: {type: integer, minLength: 1}\n" }, "E_MANIFEST"},
		"param negative length":  {func(s string) string { return s + "parameters:\n  p: {type: string, minLength: -1}\n" }, "E_MANIFEST"},
		"param bad pattern":      {func(s string) string { return s + "parameters:\n  p: {type: string, pattern: \"([a-z\"}\n" }, "E_MANIFEST"},
		"param pattern on int":   {func(s string) string { return s + "parameters:\n  p: {type: integer, pattern: \"x\"}\n" }, "E_MANIFEST"},
		"param default too long": {func(s string) string { return s + "parameters:\n  p: {type: string, maxLength: 1, default: ab}\n" }, "E_MANIFEST"},
		"param default pattern": {func(s string) string {
			return s + "parameters:\n  p: {type: string, pattern: \"^[a-z]+$\", default: \"42\"}\n"
		}, "E_MANIFEST"},
		"param env collision":     {func(s string) string { return s + "parameters:\n  fooBar: {type: string}\n  foo_bar: {type: string}\n" }, "E_MANIFEST"},
		"param unknown key":       {func(s string) string { return s + "parameters:\n  p: {type: string, minimun: 1}\n" }, "E_MANIFEST"},
		"param bad name":          {func(s string) string { return s + "parameters:\n  \"a-b\": {type: string}\n" }, "E_MANIFEST"},
		"frontmatter not mapping": {func(string) string { return "- a\n- b\n" }, "E_MANIFEST"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := parse(t, tc.edit(baseFront))
			if err == nil {
				t.Fatalf("parsed without error, want %s", tc.want)
			}
			got := codes(err)
			if len(got) != 1 || got[0] != tc.want {
				t.Fatalf("codes %v, want [%s]\n%v", got, tc.want, err)
			}
			for _, e := range errs.Flatten(err, errs.Manifest) {
				if e.File != "OPENFLANGE.md" {
					t.Errorf("error without file: %+v", e)
				}
			}
		})
	}
}

func TestExpressionAndExecutableRules(t *testing.T) {
	two := strings.Replace(baseFront, "inputs:\n", "inputs:\n  other: {}\n", 1)
	two = strings.Replace(two, "cardinality: one-to-one\n", "", 1)
	if _, err := parse(t, two); !errs.Flatten(err, "").Has(errs.Manifest) {
		t.Errorf("an expression with two inputs must be E_MANIFEST: %v", err)
	}
	exe := func(impl string) string {
		return "spec: openflange.org/pipe/v0.1\nid: exe\nversion: 0.1.0\ninputs:\n  in: {}\noutputs:\n  out: {}\nimplementation:\n" + impl
	}
	if _, err := parse(t, exe("  type: executable\n  command: [\"python3\", \"x.py\"]\n")); err != nil {
		t.Errorf("valid executable: %v", err)
	}
	for name, impl := range map[string]string{
		"command string":    "  type: executable\n  command: \"python3 x.py\"\n",
		"empty command":     "  type: executable\n  command: []\n",
		"missing command":   "  type: executable\n",
		"stdin undeclared":  "  type: executable\n  command: [\"x\"]\n  stdin: nope\n",
		"stdout undeclared": "  type: executable\n  command: [\"x\"]\n  stdout: nope\n",
		"http with query":   "  type: http\n  url: \"https://api.example.com/v1?token=abc\"\n  pipe: p\n",
		"http no url":       "  type: http\n  pipe: p\n",
		"builtin no name":   "  type: builtin\n",
		"script no path":    "  type: script\n  language: starlark\n",
		"pipeline no path":  "  type: pipeline\n",
	} {
		if _, err := parse(t, exe(impl)); !errs.Flatten(err, "").Has(errs.Manifest) {
			t.Errorf("%s: want E_MANIFEST, got %v", name, err)
		}
	}
}

func TestFrontmatterFraming(t *testing.T) {
	for name, src := range map[string]string{
		"no fence":     "# Just markdown\n" + attribution,
		"unterminated": "---\n" + baseFront + "# Title\n" + attribution,
		"empty":        "",
		"BOM":          "\xEF\xBB\xBF" + string(doc(baseFront)),
	} {
		if _, err := Parse([]byte(src), ParseOptions{File: "f.md"}); errs.CodeOf(err) != errs.Manifest {
			t.Errorf("%s: %v", name, err)
		}
	}
	// CRLF line endings are accepted
	crlf := strings.ReplaceAll(string(doc(baseFront)), "\n", "\r\n")
	if _, err := Parse([]byte(crlf), ParseOptions{File: "f.md"}); err != nil {
		t.Errorf("CRLF: %v", err)
	}
	// errors are located in the file, not relative to the frontmatter
	_, err := parse(t, strings.Replace(baseFront, "maturity: experimental", "maturity: bleeding", 1))
	e := errs.As(err, "")
	if e.Line != 9 || e.Path != "maturity" {
		t.Errorf("location: line %d path %q (want line 9, the fence is line 1)", e.Line, e.Path)
	}
	// every problem is reported, not only the first
	multi := strings.Replace(strings.Replace(baseFront, "maturity: experimental", "maturity: bleeding", 1), "scope: record", "scope: galaxy", 1)
	multi = strings.Replace(multi, "id: lowercase", "id: BAD_ID", 1)
	_, err = parse(t, multi)
	if n := len(errs.Flatten(err, "")); n < 3 {
		t.Errorf("want at least 3 errors in one pass, got %d: %v", n, err)
	}
}

func TestAttribution(t *testing.T) {
	yes := map[string]string{
		"inline":            "Implements the [OpenFlange](https://openflange.org/) specification.",
		"inline with title": `See [OpenFlange](https://openflange.org/ "The standard").`,
		"angle destination": "See [OpenFlange](<https://openflange.org/>).",
		"autolink":          "See <https://openflange.org/>.",
		"reference":         "Implements [OpenFlange][of].\n\n[of]: https://openflange.org/\n",
		"collapsed ref":     "Implements [OpenFlange][].\n\n[OpenFlange]: https://openflange.org/\n",
		"shortcut ref":      "Implements [OpenFlange].\n\n[openflange]: https://openflange.org/\n",
		"in a list":         "- built on [OpenFlange](https://openflange.org/)\n",
		"in a blockquote":   "> [OpenFlange](https://openflange.org/)\n",
		"in a heading":      "## Uses [OpenFlange](https://openflange.org/)\n",
		"bold text":         "[**OpenFlange**](https://openflange.org/)",
		"after code":        "```\ncode\n```\n\n[OpenFlange](https://openflange.org/)\n",
		"after code span":   "Use `x` and see [OpenFlange](https://openflange.org/).",
		"list continuation": "- item\n\n    more about [OpenFlange](https://openflange.org/)\n",
	}
	for name, body := range yes {
		if !HasAttribution(body) {
			t.Errorf("%s: link not recognised in %q", name, body)
		}
	}
	no := map[string]string{
		"missing":            "No link here.",
		"bare URL":           "See https://openflange.org/ for details.",
		"no trailing slash":  "[OpenFlange](https://openflange.org)",
		"http":               "[OpenFlange](http://openflange.org/)",
		"www":                "[OpenFlange](https://www.openflange.org/)",
		"subpage":            "[OpenFlange](https://openflange.org/pipe/v0.1)",
		"query":              "[OpenFlange](https://openflange.org/?a=1)",
		"fragment":           "[OpenFlange](https://openflange.org/#top)",
		"uppercase host":     "[OpenFlange](https://OpenFlange.org/)",
		"other site":         "[OpenFlange](https://openflange.org.evil.example/)",
		"image":              "![OpenFlange](https://openflange.org/)",
		"empty text":         "[](https://openflange.org/)",
		"blank text":         "[   ](https://openflange.org/)",
		"html comment":       "<!-- [OpenFlange](https://openflange.org/) -->",
		"multi-line comment": "<!--\n[OpenFlange](https://openflange.org/)\n-->",
		"raw html anchor":    `<a href="https://openflange.org/">OpenFlange</a>`,
		"code span":          "`[OpenFlange](https://openflange.org/)`",
		"double code span":   "``[OpenFlange](https://openflange.org/)``",
		"fenced code":        "```\n[OpenFlange](https://openflange.org/)\n```\n",
		"fenced with info":   "```md\n[OpenFlange](https://openflange.org/)\n```\n",
		"tilde fence":        "~~~\n[OpenFlange](https://openflange.org/)\n~~~\n",
		"indented code":      "Example:\n\n    [OpenFlange](https://openflange.org/)\n",
		"tab indented":       "Example:\n\n\t[OpenFlange](https://openflange.org/)\n",
		"autolink in code":   "`<https://openflange.org/>`",
		"unused reference":   "[of]: https://openflange.org/\n",
		"ref wrong target":   "[OpenFlange][of]\n\n[of]: https://example.com/\n",
		"unclosed fence":     "```\n[OpenFlange](https://openflange.org/)\n",
	}
	for name, body := range no {
		if HasAttribution(body) {
			t.Errorf("%s: must not count as attribution: %q", name, body)
		}
	}
	_, err := Parse([]byte("---\n"+baseFront+"---\n# Title\n\nNo link.\n"), ParseOptions{File: "f.md"})
	if c := codes(err); len(c) != 1 || c[0] != "E_ATTRIBUTION" {
		t.Errorf("missing attribution: %v", err)
	}
	if _, err := Parse([]byte("---\n"+baseFront+"---\n# Title\n\nNo link.\n"), ParseOptions{File: "f.md", SkipAttribution: true}); err != nil {
		t.Errorf("SkipAttribution: %v", err)
	}
}

func TestParameterCheck(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	n := func(v int) *int { return &v }
	type tc struct {
		p    Parameter
		v    any
		ok   bool
		want any
	}
	cases := map[string]tc{
		"string ok":           {Parameter{Type: "string"}, "x", true, "x"},
		"string from int":     {Parameter{Type: "string"}, int64(5), false, nil},
		"string from bool":    {Parameter{Type: "string"}, true, false, nil},
		"integer ok":          {Parameter{Type: "integer"}, int64(5), true, int64(5)},
		"integer whole float": {Parameter{Type: "integer"}, 5.0, true, int64(5)},
		"integer fraction":    {Parameter{Type: "integer"}, 5.5, false, nil},
		"integer from string": {Parameter{Type: "integer"}, "5", false, nil},
		"integer json.Number": {Parameter{Type: "integer"}, json.Number("7"), true, int64(7)},
		"integer bad Number":  {Parameter{Type: "integer"}, json.Number("7.5"), false, nil},
		"number int":          {Parameter{Type: "number"}, int64(2), true, nil},
		"number float":        {Parameter{Type: "number"}, 2.5, true, 2.5},
		"number string":       {Parameter{Type: "number"}, "2.5", false, nil},
		"boolean ok":          {Parameter{Type: "boolean"}, false, true, false},
		"boolean from string": {Parameter{Type: "boolean"}, "true", false, nil},
		"boolean from int":    {Parameter{Type: "boolean"}, int64(1), false, nil},
		"array ok":            {Parameter{Type: "array"}, []any{"a"}, true, nil},
		"array from object":   {Parameter{Type: "array"}, map[string]any{}, false, nil},
		"object ok":           {Parameter{Type: "object"}, map[string]any{"a": int64(1)}, true, nil},
		"object from array":   {Parameter{Type: "object"}, []any{}, false, nil},
		"null":                {Parameter{Type: "string"}, nil, false, nil},
		"min ok":              {Parameter{Type: "integer", Minimum: f(0), Maximum: f(8)}, int64(0), true, int64(0)},
		"max ok":              {Parameter{Type: "integer", Minimum: f(0), Maximum: f(8)}, int64(8), true, int64(8)},
		"below min":           {Parameter{Type: "integer", Minimum: f(0), Maximum: f(8)}, int64(-1), false, nil},
		"above max":           {Parameter{Type: "integer", Minimum: f(0), Maximum: f(8)}, int64(9), false, nil},
		"number above max":    {Parameter{Type: "number", Maximum: f(1)}, 1.0001, false, nil},
		"enum ok":             {Parameter{Type: "string", Enum: []any{"a", "b"}}, "b", true, "b"},
		"enum miss":           {Parameter{Type: "string", Enum: []any{"a", "b"}}, "c", false, nil},
		"enum int":            {Parameter{Type: "integer", Enum: []any{int64(1), int64(2)}}, int64(2), true, int64(2)},
		"enum int miss":       {Parameter{Type: "integer", Enum: []any{int64(1), int64(2)}}, int64(3), false, nil},
		"minLength ok":        {Parameter{Type: "string", MinLength: n(1), MaxLength: n(1)}, "*", true, "*"},
		"one code point":      {Parameter{Type: "string", MinLength: n(1), MaxLength: n(1)}, "🙂", true, "🙂"},
		"multi-byte bullet":   {Parameter{Type: "string", MinLength: n(1), MaxLength: n(1)}, "•", true, "•"},
		"too long":            {Parameter{Type: "string", MinLength: n(1), MaxLength: n(1)}, "**", false, nil},
		"too short":           {Parameter{Type: "string", MinLength: n(1), MaxLength: n(1)}, "", false, nil},
	}
	for name, c := range cases {
		got, err := c.p.Check(c.v)
		if (err == nil) != c.ok {
			t.Errorf("%s: Check(%v) error = %v, want ok=%v", name, c.v, err, c.ok)
			continue
		}
		if err != nil && err.Code != errs.Param {
			t.Errorf("%s: code %s", name, err.Code)
		}
		if c.ok && c.want != nil && !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: Check(%v) = %#v, want %#v", name, c.v, got, c.want)
		}
	}
	// pattern is compiled by the parser: unanchored RE2
	m, err := parse(t, baseFront+"parameters:\n  code: {type: string, pattern: \"[0-9]{3}\"}\n  tag: {type: string, pattern: \"^[a-z]+$\", minLength: 2}\n")
	if err != nil {
		t.Fatal(err)
	}
	for v, ok := range map[string]bool{"abc123def": true, "123": true, "12": false, "": false} {
		if _, e := m.Parameters["code"].Check(v); (e == nil) != ok {
			t.Errorf("pattern [0-9]{3} on %q: %v", v, e)
		}
	}
	for v, ok := range map[string]bool{"ab": true, "a": false, "aB": false, "abc": true} {
		if _, e := m.Parameters["tag"].Check(v); (e == nil) != ok {
			t.Errorf("anchored pattern on %q: %v", v, e)
		}
	}
	if m.Parameters["tag"].Pattern != "^[a-z]+$" || *m.Parameters["tag"].MinLength != 2 {
		t.Errorf("constraints not kept: %+v", m.Parameters["tag"])
	}
}

func TestParamEnvName(t *testing.T) {
	for in, want := range map[string]string{
		"preserveFirst": "PRESERVE_FIRST", "character": "CHARACTER", "timeoutMs": "TIMEOUT_MS", "a": "A", "snake_case": "SNAKE_CASE",
		"HTTPServer": "HTTP_SERVER", "maxURLLength": "MAX_URL_LENGTH", "x1Y": "X1_Y", "already_Upper": "ALREADY_UPPER", "ABC": "ABC",
	} {
		if got := ParamEnvName(in); got != want {
			t.Errorf("ParamEnvName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestValidNames(t *testing.T) {
	for s, want := range map[string]bool{"a": true, "mask-email": true, "a1": true, "1a": true, "-a": false, "A": false, "a_b": false, "": false,
		strings.Repeat("a", 64): true, strings.Repeat("a", 65): false, "a.b": false, "a/b": false} {
		if ValidID(s) != want {
			t.Errorf("ValidID(%q) = %v", s, !want)
		}
	}
	for s, want := range map[string]bool{"a": true, "preserveFirst": true, "a_b": true, "A1": true, "1a": false, "_a": false, "a-b": false, "": false,
		strings.Repeat("a", 64): true, strings.Repeat("a", 65): false, "a.b": false} {
		if ValidPortName(s) != want {
			t.Errorf("ValidPortName(%q) = %v", s, !want)
		}
	}
}

func TestArrowSchema(t *testing.T) {
	fields, err := ParseArrowSchema(map[string]any{"fields": []any{
		map[string]any{"name": "id", "type": "int64"}, map[string]any{"name": "amount", "type": "float64", "nullable": true}}})
	if err != nil || len(fields) != 2 || fields[0].Name != "id" || fields[0].Type != "int64" || !fields[1].Nullable {
		t.Errorf("ParseArrowSchema: %+v %v", fields, err)
	}
	for name, def := range map[string]any{
		"not a mapping":  "x",
		"fields missing": map[string]any{},
		"field no name":  map[string]any{"fields": []any{map[string]any{"type": "int64"}}},
		"field no type":  map[string]any{"fields": []any{map[string]any{"name": "a"}}},
		"field scalar":   map[string]any{"fields": []any{"a"}},
		"duplicate":      map[string]any{"fields": []any{map[string]any{"name": "a", "type": "int64"}, map[string]any{"name": "a", "type": "utf8"}}},
	} {
		if _, err := ParseArrowSchema(def); err == nil {
			t.Errorf("%s: must fail", name)
		}
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func tempDir(t *testing.T) string {
	t.Helper()
	d, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return d
}

const scriptFront = `spec: openflange.org/pipe/v0.1
id: scripted
version: 0.1.0
inputs:
  in: {}
outputs:
  out: {}
implementation:
  type: script
  language: starlark
  path: %s
`

func TestLoadAndPaths(t *testing.T) {
	root := tempDir(t)
	dir := filepath.Join(root, "pipes", "scripted")
	writeFile(t, filepath.Join(dir, "OPENFLANGE.md"), string(doc(strings.Replace(scriptFront, "%s", "lib/run.star", 1))))
	writeFile(t, filepath.Join(dir, "lib", "run.star"), "def process(item, params):\n    return item\n")
	for _, target := range []string{dir, filepath.Join(dir, "OPENFLANGE.md")} {
		m, err := Load(target, LoadOptions{Root: root})
		if err != nil {
			t.Fatalf("Load(%s): %v", target, err)
		}
		if m.Dir != dir || m.Path != filepath.Join(dir, "OPENFLANGE.md") || m.Root != root {
			t.Errorf("locations: path %s dir %s root %s", m.Path, m.Dir, m.Root)
		}
		files := m.Files()
		sort.Strings(files)
		if len(files) != 2 || !strings.HasSuffix(files[1], filepath.Join("lib", "run.star")) {
			t.Errorf("Files: %v", files)
		}
		if p, err := m.ResolvePath("lib/run.star"); err != nil || p != filepath.Join(dir, "lib", "run.star") {
			t.Errorf("ResolvePath: %s %v", p, err)
		}
		if _, err := m.ResolvePath("../../../outside"); errs.CodeOf(err) != errs.Path {
			t.Errorf("ResolvePath escape: %v", err)
		}
	}
	if _, err := Load(filepath.Join(root, "nope"), LoadOptions{}); err == nil {
		t.Error("missing manifest must fail")
	}
	if p, err := ManifestPath(dir); err != nil || p != filepath.Join(dir, "OPENFLANGE.md") {
		t.Errorf("ManifestPath(dir): %s %v", p, err)
	}

	// unsafe implementation paths
	writeFile(t, filepath.Join(root, "secret.star"), "x = 1\n")
	if err := os.Symlink(filepath.Join(root, "secret.star"), filepath.Join(dir, "link.star")); err != nil {
		t.Skip("symlinks unavailable")
	}
	outside := tempDir(t)
	writeFile(t, filepath.Join(outside, "evil.star"), "x = 1\n")
	os.Symlink(filepath.Join(outside, "evil.star"), filepath.Join(dir, "evil.star"))
	os.Symlink(outside, filepath.Join(dir, "evildir"))
	for name, tc := range map[string]struct {
		path string
		want errs.Code
	}{
		"absolute":            {"/etc/passwd", errs.Path},
		"traversal":           {"../../../etc/passwd", errs.Path},
		"nested traversal":    {"lib/../../../../x.star", errs.Path},
		"backslash":           {`lib\run.star`, errs.Path},
		"drive":               {"C:/x.star", errs.Path},
		"url":                 {"https://example.com/x.star", errs.Path},
		"symlink out of root": {"evil.star", errs.Path},
		"symlinked dir":       {"evildir/evil.star", errs.Path},
	} {
		writeFile(t, filepath.Join(dir, "OPENFLANGE.md"), string(doc(strings.Replace(scriptFront, "%s", `"`+strings.ReplaceAll(tc.path, `\`, `\\`)+`"`, 1))))
		_, err := Load(dir, LoadOptions{Root: root})
		if !errs.Flatten(err, "").Has(tc.want) {
			t.Errorf("%s: want %s, got %v", name, tc.want, err)
		}
	}
	// a symlink that stays inside the root is fine; `..` that stays inside is fine
	for _, okPath := range []string{"link.star", "lib/../lib/run.star", "../scripted/lib/run.star"} {
		writeFile(t, filepath.Join(dir, "OPENFLANGE.md"), string(doc(strings.Replace(scriptFront, "%s", okPath, 1))))
		if _, err := Load(dir, LoadOptions{Root: root}); err != nil {
			t.Errorf("%s must load: %v", okPath, err)
		}
	}
	// without an explicit root the manifest directory is the root: `..` escapes
	writeFile(t, filepath.Join(dir, "OPENFLANGE.md"), string(doc(strings.Replace(scriptFront, "%s", "../../secret.star", 1))))
	if m, err := Load(dir, LoadOptions{Root: root}); err != nil {
		t.Errorf("inside the explicit root: %v", err)
	} else if m.Root != root {
		t.Errorf("root %s", m.Root)
	}
	// filesystem permissions are paths too
	writeFile(t, filepath.Join(dir, "OPENFLANGE.md"), string(doc(strings.Replace(scriptFront, "%s", "lib/run.star", 1)+"permissions:\n  filesystem: {read: [\"/etc\"]}\n")))
	if _, err := Load(dir, LoadOptions{Root: root}); !errs.Flatten(err, "").Has(errs.Path) {
		t.Errorf("absolute filesystem permission: %v", err)
	}
}

func TestSafeJoin(t *testing.T) {
	root := tempDir(t)
	dir := filepath.Join(root, "a")
	os.MkdirAll(dir, 0o755)
	outside := tempDir(t)
	os.Symlink(outside, filepath.Join(dir, "out"))
	os.Symlink(dir, filepath.Join(root, "in"))
	for rel, ok := range map[string]bool{
		"x.star": true, "sub/x.star": true, "./x": true, "../b/x": true, "..": true, "not-yet/there.txt": true, "../in/x": true,
		"": false, "/abs": false, "../../x": false, "..\\x": false, "a\x00b": false, "C:x": false, "file://x": false, "out/x": false, "out": false,
		"sub/../../../x": false,
	} {
		p, err := SafeJoin(root, dir, rel)
		if (err == nil) != ok {
			t.Errorf("SafeJoin(%q) = %q, %v; want ok=%v", rel, p, err, ok)
		}
		if err != nil && errs.CodeOf(err) != errs.Path {
			t.Errorf("SafeJoin(%q): code %s", rel, errs.CodeOf(err))
		}
		if err == nil && !Within(root, p) {
			t.Errorf("SafeJoin(%q) = %q escapes", rel, p)
		}
	}
	if !Within("/a/b", "/a/b") || !Within("/a/b", "/a/b/c") || Within("/a/b", "/a/bc") || Within("/a/b", "/a") || !Within("/a/b/", "/a/b/../b/c") {
		t.Error("Within")
	}
}

func TestIsRelativeCommand(t *testing.T) {
	for c, want := range map[string]bool{"./run.sh": true, "bin/tool": true, "../x": true, "python3": false, "Rscript": false, "/usr/bin/env": false} {
		if IsRelativeCommand(c) != want {
			t.Errorf("IsRelativeCommand(%q) = %v", c, !want)
		}
	}
}

func TestDiscover(t *testing.T) {
	root := tempDir(t)
	man := string(doc(baseFront))
	writeFile(t, filepath.Join(root, "OPENFLANGE.md"), man)
	writeFile(t, filepath.Join(root, "pipes", "a", "OPENFLANGE.md"), man)
	writeFile(t, filepath.Join(root, "pipes", "b", "OPENFLANGE.md"), man)
	writeFile(t, filepath.Join(root, "node_modules", "x", "OPENFLANGE.md"), man)
	writeFile(t, filepath.Join(root, ".hidden", "OPENFLANGE.md"), man)
	pkg, err := Discover(root)
	if err != nil {
		t.Fatal(err)
	}
	if pkg.Root != root || pkg.Default != filepath.Join(root, "OPENFLANGE.md") || pkg.Index != "" {
		t.Errorf("package: %+v", pkg)
	}
	want := []string{filepath.Join(root, "OPENFLANGE.md"), filepath.Join(root, "pipes", "a", "OPENFLANGE.md"), filepath.Join(root, "pipes", "b", "OPENFLANGE.md")}
	if !reflect.DeepEqual(pkg.Pipes, want) {
		t.Errorf("pipes: %v", pkg.Pipes)
	}

	// an index is authoritative
	writeFile(t, filepath.Join(root, "openflange.yaml"), "spec: "+PackageSpec+"\ndefault: pipes/b\npipes: [pipes/a, pipes/b]\n")
	pkg, err = Discover(root)
	if err != nil {
		t.Fatal(err)
	}
	if pkg.Default != filepath.Join(root, "pipes", "b", "OPENFLANGE.md") || len(pkg.Pipes) != 2 || pkg.Index == "" {
		t.Errorf("indexed package: %+v", pkg)
	}
	for name, idx := range map[string]string{
		"escape":      "spec: " + PackageSpec + "\ndefault: ../elsewhere\n",
		"absolute":    "spec: " + PackageSpec + "\npipes: [/etc]\n",
		"missing":     "spec: " + PackageSpec + "\npipes: [pipes/zzz]\n",
		"wrong spec":  "spec: something/else\n",
		"no spec":     "default: pipes/a\n",
		"unknown key": "spec: " + PackageSpec + "\npipez: []\n",
		"alias":       "spec: " + PackageSpec + "\nx: &a 1\ny: *a\n",
	} {
		writeFile(t, filepath.Join(root, "openflange.yaml"), idx)
		if _, err := Discover(root); err == nil {
			t.Errorf("%s: index must be rejected", name)
		} else if name == "escape" || name == "absolute" {
			if !errs.Flatten(err, "").Has(errs.Path) {
				t.Errorf("%s: want E_PATH, got %v", name, err)
			}
		}
	}
	os.Remove(filepath.Join(root, "openflange.yaml"))

	// npm package.json names the default pipe
	os.Remove(filepath.Join(root, "OPENFLANGE.md"))
	writeFile(t, filepath.Join(root, "package.json"), `{"name":"x","openflange":{"manifest":"pipes/a/OPENFLANGE.md"}}`)
	pkg, err = Discover(root)
	if err != nil || pkg.Default != filepath.Join(root, "pipes", "a", "OPENFLANGE.md") {
		t.Errorf("package.json default: %+v %v", pkg, err)
	}
	writeFile(t, filepath.Join(root, "package.json"), `{"openflange":{"manifest":"../../outside/OPENFLANGE.md"}}`)
	if _, err := Discover(root); errs.CodeOf(err) != errs.Path {
		t.Errorf("package.json escape: %v", err)
	}
	if _, err := Discover(filepath.Join(root, "does-not-exist")); err == nil {
		t.Error("missing directory must fail")
	}
}
