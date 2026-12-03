package errs

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestNewAndBuilders(t *testing.T) {
	e := New(Ref, "unknown node %q", "x")
	if e.Code != Ref || e.Message != `unknown node "x"` {
		t.Fatalf("got %+v", e)
	}
	e2 := e.At("p.yaml", 3, 7).WithPath("nodes.x").WithNode("x").WithPort("out").WithHint("try %s", "y").WithDetail("k", 1)
	if e.File != "" || e.Hint != "" || e.Details != nil {
		t.Fatalf("builders must copy, original changed: %+v", e)
	}
	if e2.File != "p.yaml" || e2.Line != 3 || e2.Column != 7 || e2.Path != "nodes.x" || e2.Node != "x" || e2.Port != "out" || e2.Hint != "try y" || e2.Details["k"] != 1 {
		t.Fatalf("got %+v", e2)
	}
	e3 := e2.WithDetail("j", 2)
	if len(e2.Details) != 1 || len(e3.Details) != 2 {
		t.Fatalf("WithDetail must not share the map: %v %v", e2.Details, e3.Details)
	}
	if got := e2.Location(); got != "p.yaml:3:7 (nodes.x)" {
		t.Errorf("Location = %q", got)
	}
	if got := e2.Error(); got != `E_REF p.yaml:3:7 (nodes.x) node=x port=out: unknown node "x"` {
		t.Errorf("Error = %q", got)
	}
	if New(Ref, "m").Location() != "" {
		t.Error("empty location expected")
	}
	if got := New(Ref, "m").At("f", 0, 0).Location(); got != "f" {
		t.Errorf("Location = %q", got)
	}
	if got := New(Ref, "m").At("f", 2, 0).Location(); got != "f:2" {
		t.Errorf("Location = %q", got)
	}
	if got := New(Ref, "m").WithPath("a.b").Location(); got != "(a.b)" {
		t.Errorf("Location = %q", got)
	}
}

func TestIsWarning(t *testing.T) {
	if !New(WarnSchema, "w").IsWarning() || New(Schema, "e").IsWarning() {
		t.Fatal("IsWarning wrong")
	}
}

func TestWrap(t *testing.T) {
	cause := errors.New("boom")
	e := Wrap(Runtime, cause, "reading %s", "f")
	if e.Message != "reading f: boom" || !errors.Is(e, cause) {
		t.Fatalf("got %+v", e)
	}
	if got := Wrap(Runtime, cause, ""); got.Message != "boom" {
		t.Errorf("message %q", got.Message)
	}
	if got := Wrap(Runtime, nil, "plain"); got.Message != "plain" {
		t.Errorf("message %q", got.Message)
	}
	inner := New(Param, "bad")
	if got := Wrap(Runtime, fmt.Errorf("ctx: %w", inner), "outer"); got != inner {
		t.Errorf("Wrap must return an existing *Error unchanged, got %+v", got)
	}
}

func TestList(t *testing.T) {
	var l List
	if l.Err() != nil {
		t.Fatal("empty list must be nil error")
	}
	if l.Error() != "no errors" {
		t.Errorf("got %q", l.Error())
	}
	l = List{New(Ref, "a"), New(Param, "b"), New(Ref, "c")}
	if l.Err() == nil || !l.Has(Param) || l.Has(Cycle) {
		t.Fatal("Has/Err wrong")
	}
	if got := l.Codes(); !reflect.DeepEqual(got, []Code{Param, Ref}) {
		t.Errorf("Codes = %v", got)
	}
	if got := l.Error(); got != "E_REF: a\nE_PARAM: b\nE_REF: c" {
		t.Errorf("Error = %q", got)
	}
	if got := (List{New(Ref, "a")}).Error(); got != "E_REF: a" {
		t.Errorf("Error = %q", got)
	}
}

func TestAsCodeOfFlatten(t *testing.T) {
	if As(nil, Runtime) != nil || CodeOf(nil) != "" || Flatten(nil, Runtime) != nil {
		t.Fatal("nil handling")
	}
	e := New(Lock, "x")
	if As(fmt.Errorf("w: %w", e), Runtime) != e {
		t.Error("As must unwrap")
	}
	l := List{New(Cycle, "c"), e}
	if As(l, Runtime).Code != Cycle || CodeOf(l) != Cycle {
		t.Error("As/CodeOf on a list must use the first error")
	}
	if As(fmt.Errorf("w: %w", l), Runtime).Code != Cycle {
		t.Error("As on a wrapped list")
	}
	plain := errors.New("plain")
	got := As(plain, Format)
	if got.Code != Format || got.Message != "plain" || !errors.Is(got, plain) {
		t.Errorf("fallback: %+v", got)
	}
	if CodeOf(plain) != "" {
		t.Error("CodeOf(plain) must be empty")
	}
	if CodeOf(e) != Lock {
		t.Error("CodeOf")
	}
	if f := Flatten(l, Runtime); len(f) != 2 {
		t.Errorf("Flatten list: %v", f)
	}
	if f := Flatten(fmt.Errorf("w: %w", l), Runtime); len(f) != 2 {
		t.Errorf("Flatten wrapped list: %v", f)
	}
	if f := Flatten(plain, Timeout); len(f) != 1 || f[0].Code != Timeout {
		t.Errorf("Flatten plain: %v", f)
	}
	if f := Flatten(e, Timeout); len(f) != 1 || f[0] != e {
		t.Errorf("Flatten single: %v", f)
	}
}

func TestJSONShape(t *testing.T) {
	b, err := json.Marshal(New(Runtime, "failed"))
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"code":"E_RUNTIME","message":"failed"}` {
		t.Errorf("minimal shape: %s", b)
	}
	full := Wrap(Runtime, errors.New("secret-cause"), "m").At("f.yaml", 2, 3).WithPath("a.b").WithNode("n").WithPort("p").WithHint("h").WithDetail("d", "v")
	b, _ = json.Marshal(full)
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"code", "message", "node", "port", "file", "line", "column", "path", "details", "hint"} {
		if _, ok := m[k]; !ok {
			t.Errorf("missing %q in %s", k, b)
		}
	}
	if len(m) != 10 {
		t.Errorf("unexpected members: %s", b)
	}
	var back Error
	if err := json.Unmarshal(b, &back); err != nil || back.Code != Runtime || back.Node != "n" {
		t.Errorf("round trip: %+v %v", back, err)
	}
	lb, _ := json.Marshal(List{New(Ref, "a")})
	if string(lb) != `[{"code":"E_REF","message":"a"}]` {
		t.Errorf("list shape: %s", lb)
	}
}

func TestNearest(t *testing.T) {
	cands := []string{"lowercase", "mask", "merge", "preserveFirst"}
	for in, want := range map[string]string{
		"lowercas":      "lowercase",
		"lowerCase":     "lowercase",
		"maks":          "mask",
		"preserveFrist": "preserveFirst",
		"zzzzzzzz":      "",
		"":              "",
	} {
		if got := Nearest(in, cands); got != want {
			t.Errorf("Nearest(%q) = %q, want %q", in, got, want)
		}
	}
	if got := Nearest("x", nil); got != "" {
		t.Errorf("no candidates: %q", got)
	}
	if h := DidYouMean("maks", cands); !strings.Contains(h, "mask") {
		t.Errorf("DidYouMean = %q", h)
	}
	if h := DidYouMean("qqqqqqqqq", cands); h != "" {
		t.Errorf("DidYouMean far = %q", h)
	}
}
