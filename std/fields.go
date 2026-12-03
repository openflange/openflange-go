package std

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/stream"
)

func init() {
	register("rename", &pipe{check: checkRename, run: runRename})
	register("cast", &pipe{check: checkCast, run: runCast})
	register("distinct", &pipe{check: checkDistinct, run: runDistinct})
}

// ---- std:rename -------------------------------------------------------------

func checkRename(ctx context.Context, n *adapter.Node) error {
	raw, ok := n.Params["mapping"].(map[string]any)
	if !ok || len(raw) == 0 {
		return errs.New(errs.Param, "parameter \"mapping\" must be a non-empty object {old: new}")
	}
	mapping := make(map[string]string, len(raw))
	targets := map[string]string{}
	for _, old := range sortedNames(raw) {
		nw, ok := raw[old].(string)
		if !ok || nw == "" {
			return errs.New(errs.Param, "parameter \"mapping\": the new name for %q must be a non-empty string", old)
		}
		if prev, dup := targets[nw]; dup {
			return errs.New(errs.Param, "parameter \"mapping\" renames both %q and %q to %q", prev, old, nw)
		}
		targets[nw] = old
		mapping[old] = nw
	}
	n.Prepared = mapping
	return nil
}

func sortedNames[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// std:rename — renames top-level fields in place (order and raw values kept).
func runRename(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	mapping, err := prepared[map[string]string](ctx, n, checkRename)
	if err != nil {
		return err
	}
	out := nio.Out("out")
	var ordinal int64
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		buf := make([]byte, 0, b.Bytes()+b.Len()*8)
		ends := make([]int, 0, b.Len())
		for _, it := range b.All() {
			ordinal++
			fs, isObj, err := it.Fields()
			if err != nil {
				return err
			}
			if !isObj {
				return errs.New(errs.Runtime, "item %d: std:rename needs JSON objects, got %s", ordinal, clip(it))
			}
			renamed := 0
			for i := range fs {
				if nw, ok := mapping[fs[i].Name]; ok {
					fs[i].Name = nw
					renamed++
				}
			}
			if renamed > 0 {
				seen := make(map[string]struct{}, len(fs))
				for i := range fs {
					if _, dup := seen[fs[i].Name]; dup {
						return errs.New(errs.Runtime, "item %d: renaming would produce the field %q twice", ordinal, fs[i].Name)
					}
					seen[fs[i].Name] = struct{}{}
				}
			}
			buf = stream.AppendObject(buf, fs)
			ends = append(ends, len(buf))
		}
		return out.Write(ctx, sliceBatch(buf, ends))
	})
}

// ---- std:cast ---------------------------------------------------------------

type castSpec struct {
	types  map[string]string
	reject bool
}

func checkCast(ctx context.Context, n *adapter.Node) error {
	raw, ok := n.Params["fields"].(map[string]any)
	if !ok || len(raw) == 0 {
		return errs.New(errs.Param, "parameter \"fields\" must be a non-empty object {name: string|integer|number|boolean}")
	}
	cs := &castSpec{types: map[string]string{}}
	for _, name := range sortedNames(raw) {
		t, _ := raw[name].(string)
		switch t {
		case "string", "integer", "number", "boolean":
			cs.types[name] = t
		default:
			return errs.New(errs.Param, "parameter \"fields\": type of %q must be string, integer, number or boolean", name)
		}
	}
	switch n.Params.String("onError") {
	case "", "fail":
	case "reject":
		cs.reject = true
	default:
		return errs.New(errs.Param, "parameter \"onError\" must be \"fail\" or \"reject\"")
	}
	n.Prepared = cs
	return nil
}

var (
	intStrRe = regexp.MustCompile(`^[-+]?[0-9]+$`)
	intLitRe = regexp.MustCompile(`^-?(0|[1-9][0-9]*)$`)
	numLitRe = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)
)

// castValue converts one raw JSON value exactly. ok=false means un-castable.
func castValue(v stream.Item, to string) (stream.Item, bool) {
	b := bytes.TrimSpace(v.Bytes())
	if len(b) == 0 {
		return v, false
	}
	var kind byte
	switch c := b[0]; {
	case c == '"':
		kind = 's'
	case c == 't' || c == 'f':
		kind = 'b'
	case c == '{' || c == '[' || c == 'n':
		kind = 'o'
	default:
		kind = 'n'
	}
	str := func() (string, bool) {
		var s string
		return s, json.Unmarshal(b, &s) == nil
	}
	switch to {
	case "string":
		switch kind {
		case 's':
			return v, true
		case 'n', 'b':
			return stream.String(string(b)), true
		}
	case "boolean":
		switch kind {
		case 'b':
			return v, true
		case 's':
			if s, ok := str(); ok && (s == "true" || s == "false") {
				return stream.Raw([]byte(s)), true
			}
		}
	case "number":
		switch kind {
		case 'n':
			return v, true
		case 's':
			if s, ok := str(); ok && numLitRe.MatchString(s) {
				return stream.Raw([]byte(s)), true
			}
		}
	case "integer":
		switch kind {
		case 's':
			s, ok := str()
			if !ok || !intStrRe.MatchString(s) {
				return v, false
			}
			neg := s[0] == '-'
			digits := strings.TrimLeft(strings.TrimLeft(s, "+-"), "0")
			if digits == "" {
				return stream.Raw([]byte("0")), true
			}
			if neg {
				digits = "-" + digits
			}
			return stream.Raw([]byte(digits)), true
		case 'n':
			lit := string(b)
			if intLitRe.MatchString(lit) {
				return v, true
			}
			// 3.0, 2e3: accepted only when the value is mathematically an
			// integer; decided on the normalised literal, without floats
			canon := string(appendCanonNumber(nil, lit))
			if canon == "0" {
				return stream.Raw([]byte("0")), true
			}
			mant, expStr, ok := strings.Cut(canon, "e")
			exp, err := strconv.Atoi(expStr)
			if !ok || err != nil || exp < 0 || exp > 4096 {
				return v, false
			}
			return stream.Raw([]byte(mant + strings.Repeat("0", exp))), true
		}
	}
	return v, false
}

// std:cast — converts the listed top-level members exactly; everything else
// is copied raw. Un-castable values fail the run, or route the whole item to
// `rejected` as {item, errors: [{field, message}]}.
func runCast(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	cs, err := prepared[*castSpec](ctx, n, checkCast)
	if err != nil {
		return err
	}
	out, rej := nio.Out("out"), nio.Out("rejected")
	canReject := cs.reject && nio.Enabled("rejected")
	var ordinal int64
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		buf := make([]byte, 0, b.Bytes()+b.Len()*4)
		ends := make([]int, 0, b.Len())
		var rejected []stream.Item
		for _, it := range b.All() {
			ordinal++
			fs, isObj, err := it.Fields()
			if err != nil {
				return err
			}
			if !isObj {
				return errs.New(errs.Runtime, "item %d: std:cast needs JSON objects, got %s", ordinal, clip(it))
			}
			var problems []stream.Item
			first := ""
			for i := range fs {
				to, ok := cs.types[fs[i].Name]
				if !ok || bytes.Equal(bytes.TrimSpace(fs[i].Value.Bytes()), []byte("null")) {
					continue
				}
				nv, ok := castValue(fs[i].Value, to)
				if !ok {
					msg := "value " + clip(fs[i].Value) + " cannot be cast to " + to
					if first == "" {
						first = "member \"" + fs[i].Name + "\": " + msg
					}
					problems = append(problems, stream.Object([]stream.Field{{Name: "field", Value: stream.String(fs[i].Name)}, {Name: "message", Value: stream.String(msg)}}))
					continue
				}
				fs[i].Value = nv
			}
			if len(problems) > 0 {
				if !canReject {
					e := errs.New(errs.Runtime, "item %d: %s", ordinal, first)
					if cs.reject {
						e = e.WithHint("onError is `reject` but the output `rejected` is not connected")
					} else {
						e = e.WithHint("set `onError: reject` and connect the output `rejected` to route such items")
					}
					return e
				}
				rejected = append(rejected, stream.Object([]stream.Field{{Name: "item", Value: it}, {Name: "errors", Value: stream.Array(problems)}}))
				continue
			}
			buf = stream.AppendObject(buf, fs)
			ends = append(ends, len(buf))
		}
		if err := out.Write(ctx, sliceBatch(buf, ends)); err != nil {
			return err
		}
		if len(rejected) > 0 {
			return rej.Write(ctx, stream.NewBatch(rejected))
		}
		return nil
	})
}

// ---- std:distinct -----------------------------------------------------------

type distinctSpec struct {
	fields  []string
	maxKeys int64
}

func checkDistinct(ctx context.Context, n *adapter.Node) error {
	ds := &distinctSpec{maxKeys: n.Params.Int("maxKeys", 1_000_000)}
	if ds.maxKeys < 1 {
		return errs.New(errs.Param, "parameter \"maxKeys\" must be >= 1")
	}
	if n.Params.Has("fields") {
		fields, ok := n.Params.Strings("fields")
		if !ok || len(fields) == 0 {
			return errs.New(errs.Param, "parameter \"fields\" must be a non-empty list of field names")
		}
		ds.fields = fields
	}
	n.Prepared = ds
	return nil
}

// std:distinct — keeps the first occurrence of every key. State is bounded
// by maxKeys keys of at most 32 bytes each (longer keys are stored as their
// SHA-256 digest).
func runDistinct(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	ds, err := prepared[*distinctSpec](ctx, n, checkDistinct)
	if err != nil {
		return err
	}
	out := nio.Out("out")
	seen := map[string]struct{}{}
	var ordinal int64
	var keyBuf []byte
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		keep := make([]stream.Item, 0, b.Len())
		for _, it := range b.All() {
			ordinal++
			var key []byte
			if ds.fields == nil {
				if keyBuf, err = canonicalJSON(keyBuf[:0], it.Bytes()); err != nil {
					return errs.New(errs.Runtime, "item %d: %s", ordinal, errs.As(err, errs.Runtime).Message)
				}
				key = keyBuf
			} else {
				fs, isObj, err := it.Fields()
				if err != nil {
					return err
				}
				if !isObj {
					return errs.New(errs.Runtime, "item %d: std:distinct with `fields` needs JSON objects, got %s", ordinal, clip(it))
				}
				keyBuf = keyBuf[:0]
				for _, name := range ds.fields {
					found := false
					for i := range fs {
						if fs[i].Name == name {
							keyBuf = append(keyBuf, 1)
							if keyBuf, err = canonicalJSON(keyBuf, fs[i].Value.Bytes()); err != nil {
								return errs.New(errs.Runtime, "item %d: %s", ordinal, errs.As(err, errs.Runtime).Message)
							}
							found = true
							break
						}
					}
					if !found {
						keyBuf = append(keyBuf, 0)
					}
					keyBuf = append(keyBuf, 0x1f)
				}
				key = keyBuf
			}
			var k string
			if len(key) > sha256.Size {
				sum := sha256.Sum256(key)
				k = string(sum[:])
			} else {
				k = string(key)
			}
			if _, dup := seen[k]; dup {
				continue
			}
			if int64(len(seen)) >= ds.maxKeys {
				return errs.New(errs.Resource, "std:distinct saw more than maxKeys=%d distinct keys", ds.maxKeys).
					WithHint("raise `maxKeys`, or reduce cardinality upstream; state must stay bounded")
			}
			seen[k] = struct{}{}
			keep = append(keep, it)
		}
		return out.Write(ctx, stream.NewBatch(keep))
	})
}
