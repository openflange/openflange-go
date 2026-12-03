// Package safeyaml parses untrusted YAML documents under the OpenFlange safe
// profile: YAML 1.2 core schema values only, no custom tags, no anchors or
// aliases, no merge keys, no duplicate keys, a single document, bounded size
// and nesting depth. It keeps key order and source positions so that callers
// can report precise locations.
package safeyaml

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/openflange/openflange-go/errs"
	"gopkg.in/yaml.v3"
)

// MaxSize is the maximum accepted document size (1 MiB).
const MaxSize = 1 << 20

// MaxDepth is the maximum nesting depth.
const MaxDepth = 64

// Pos is a 1-based source position.
type Pos struct{ Line, Column int }

// Doc is a parsed document. Value is built from map[string]any, []any,
// string, bool, nil, int64, float64 and json.Number (integers beyond int64).
type Doc struct {
	Value any
	File  string
	pos   map[string]Pos
	keys  map[string][]string
}

// Options tunes Parse.
type Options struct {
	File       string    // reported in error locations
	LineOffset int       // added to every line (frontmatter inside Markdown)
	Code       errs.Code // error code for violations; default E_MANIFEST
	// ExactNumbers keeps non-integer numbers written in JSON number syntax
	// as json.Number literals instead of float64, so no digit is lost.
	ExactNumbers bool
}

// Parse parses one YAML document under the safe profile.
func Parse(data []byte, o Options) (*Doc, error) {
	code := o.Code
	if code == "" {
		code = errs.Manifest
	}
	if len(data) > MaxSize {
		return nil, errs.New(code, "YAML document is %d bytes; the limit is %d (1 MiB)", len(data), MaxSize).At(o.File, 0, 0)
	}
	if bytes.HasPrefix(data, []byte{0xEF, 0xBB, 0xBF}) {
		return nil, errs.New(code, "byte order mark is not allowed").At(o.File, 1, 1)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var root yaml.Node
	if err := dec.Decode(&root); err != nil {
		if errors.Is(err, io.EOF) {
			return &Doc{Value: nil, File: o.File, pos: map[string]Pos{}, keys: map[string][]string{}}, nil
		}
		return nil, errs.New(code, "invalid YAML: %s", strings.TrimPrefix(err.Error(), "yaml: ")).At(o.File, 0, 0)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil {
		return nil, errs.New(code, "multiple YAML documents are not allowed").At(o.File, extra.Line+o.LineOffset, extra.Column)
	}
	d := &Doc{File: o.File, pos: map[string]Pos{}, keys: map[string][]string{}}
	c := &conv{d: d, o: o, code: code}
	n := &root
	if n.Kind == yaml.DocumentNode {
		if len(n.Content) == 0 {
			return d, nil
		}
		n = n.Content[0]
	}
	v, err := c.node(n, "", 0)
	if err != nil {
		return nil, err
	}
	d.Value = v
	return d, nil
}

type conv struct {
	d    *Doc
	o    Options
	code errs.Code
}

func (c *conv) errAt(n *yaml.Node, path, format string, args ...any) error {
	return errs.New(c.code, format, args...).At(c.o.File, n.Line+c.o.LineOffset, n.Column).WithPath(path)
}

// Join appends a key to a YAML path.
func Join(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

// Index appends a sequence index to a YAML path.
func Index(path string, i int) string { return path + "[" + strconv.Itoa(i) + "]" }

func (c *conv) node(n *yaml.Node, path string, depth int) (any, error) {
	if depth > MaxDepth {
		return nil, c.errAt(n, path, "YAML nesting exceeds %d levels", MaxDepth)
	}
	if n.Kind == yaml.AliasNode || n.Alias != nil {
		return nil, c.errAt(n, path, "YAML aliases are not allowed")
	}
	if n.Anchor != "" {
		return nil, c.errAt(n, path, "YAML anchors are not allowed")
	}
	c.d.pos[path] = Pos{n.Line + c.o.LineOffset, n.Column}
	switch n.Kind {
	case yaml.MappingNode:
		if n.Tag != "!!map" && n.Tag != "" {
			return nil, c.errAt(n, path, "custom YAML tag %q is not allowed", n.Tag)
		}
		m := make(map[string]any, len(n.Content)/2)
		keys := make([]string, 0, len(n.Content)/2)
		for i := 0; i+1 < len(n.Content); i += 2 {
			k, v := n.Content[i], n.Content[i+1]
			if k.Kind != yaml.ScalarNode {
				return nil, c.errAt(k, path, "mapping keys must be scalars")
			}
			if k.Tag == "!!merge" {
				return nil, c.errAt(k, path, "YAML merge keys are not allowed")
			}
			if k.Anchor != "" || k.Alias != nil {
				return nil, c.errAt(k, path, "YAML anchors/aliases are not allowed")
			}
			if !coreTag(k.Tag) {
				return nil, c.errAt(k, path, "custom YAML tag %q is not allowed", k.Tag)
			}
			key := k.Value
			if _, dup := m[key]; dup {
				e := errs.New(errs.Duplicate, "duplicate key %q", key).At(c.o.File, k.Line+c.o.LineOffset, k.Column).WithPath(Join(path, key))
				if p, ok := c.d.pos[Join(path, key)]; ok {
					e = e.WithHint("first defined on line %d; names must be unique", p.Line)
				}
				return nil, e
			}
			val, err := c.node(v, Join(path, key), depth+1)
			if err != nil {
				return nil, err
			}
			// position of an entry = position of its key
			c.d.pos[Join(path, key)] = Pos{k.Line + c.o.LineOffset, k.Column}
			m[key] = val
			keys = append(keys, key)
		}
		c.d.keys[path] = keys
		return m, nil
	case yaml.SequenceNode:
		if n.Tag != "!!seq" && n.Tag != "" {
			return nil, c.errAt(n, path, "custom YAML tag %q is not allowed", n.Tag)
		}
		out := make([]any, 0, len(n.Content))
		for i, e := range n.Content {
			v, err := c.node(e, Index(path, i), depth+1)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case yaml.ScalarNode:
		return c.scalar(n, path)
	}
	return nil, c.errAt(n, path, "unsupported YAML node")
}

func coreTag(t string) bool {
	switch t {
	case "", "!!str", "!!int", "!!float", "!!bool", "!!null", "!!timestamp":
		return true
	}
	return false
}

func (c *conv) scalar(n *yaml.Node, path string) (any, error) {
	if !coreTag(n.Tag) {
		return nil, c.errAt(n, path, "custom YAML tag %q is not allowed", n.Tag)
	}
	switch n.Tag {
	case "!!null":
		return nil, nil
	case "!!bool":
		var b bool
		if err := n.Decode(&b); err != nil {
			return nil, c.errAt(n, path, "invalid boolean %q", n.Value)
		}
		return b, nil
	case "!!int":
		var i int64
		if err := n.Decode(&i); err == nil {
			return i, nil
		}
		s := strings.ReplaceAll(n.Value, "_", "")
		if isDecimalInt(s) {
			return json.Number(strings.TrimPrefix(s, "+")), nil
		}
		return nil, c.errAt(n, path, "integer %q is out of range", n.Value)
	case "!!float":
		// yaml.v3 resolves a decimal integer beyond the uint64 range as a
		// float; keep its literal instead of silently rounding it.
		if s := strings.ReplaceAll(n.Value, "_", ""); n.Style == 0 && isDecimalInt(s) {
			return json.Number(strings.TrimPrefix(s, "+")), nil
		}
		var f float64
		if err := n.Decode(&f); err != nil {
			return nil, c.errAt(n, path, "invalid number %q", n.Value)
		}
		if math.IsInf(f, 0) || math.IsNaN(f) {
			return nil, c.errAt(n, path, "non-finite number %q is not allowed", n.Value)
		}
		if c.o.ExactNumbers {
			if json.Valid([]byte(n.Value)) {
				return json.Number(n.Value), nil
			}
			if strconv.FormatFloat(f, 'g', -1, 64) != strings.ToLower(n.Value) && len(n.Value) > 15 {
				return nil, c.errAt(n, path, "number %q cannot be represented exactly; write it in JSON number syntax", n.Value)
			}
		}
		return f, nil
	default: // !!str, !!timestamp (the core schema has no timestamp type)
		return n.Value, nil
	}
}

func isDecimalInt(s string) bool {
	s = strings.TrimLeft(s, "+-")
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// Pos returns the position recorded for a YAML path (zero if unknown).
func (d *Doc) Pos(path string) Pos { return d.pos[path] }

// Keys returns the keys of the mapping at path in document order.
func (d *Doc) Keys(path string) []string { return d.keys[path] }

// Errf builds an error located at the given YAML path. Unknown paths fall
// back to the nearest known ancestor.
func (d *Doc) Errf(code errs.Code, path, format string, args ...any) *errs.Error {
	p := path
	pos, ok := d.pos[p]
	for !ok && p != "" {
		if i := strings.LastIndexAny(p, ".["); i >= 0 {
			p = p[:i]
		} else {
			p = ""
		}
		pos, ok = d.pos[p]
	}
	return errs.New(code, format, args...).At(d.File, pos.Line, pos.Column).WithPath(path)
}

// ToJSON converts a safeyaml value to JSON bytes.
func ToJSON(v any) ([]byte, error) { return json.Marshal(v) }

// TypeName describes a value for error messages.
func TypeName(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string:
		return "string"
	case bool:
		return "boolean"
	case int64, json.Number:
		return "integer"
	case float64:
		return "number"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	}
	return fmt.Sprintf("%T", v)
}
