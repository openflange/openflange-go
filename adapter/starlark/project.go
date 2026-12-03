package starlark

import (
	"bytes"

	sl "go.starlark.net/starlark"
	"go.starlark.net/syntax"

	"github.com/openflange/openflange-go/stream"
)

// Projection: most expressions touch a few members of a record
// (`item["age"] >= 21`). When every use of the item variable in an
// expression is an index with a string literal, decoding only those members
// is observationally equivalent to decoding the whole object — the
// expression cannot tell the difference — and avoids building a dict of all
// members for every record.

const maxProjectedKeys = 16

// projectedKeys returns the literal keys with which the variable `name` is
// indexed in expr, and whether projection is safe: false as soon as the
// variable is used in any other way (passed to a function, iterated,
// compared, `.get`, …).
func projectedKeys(expr syntax.Expr, name string) (keys []string, ok bool) {
	ok = true
	syntax.Walk(expr, func(n syntax.Node) bool {
		if !ok {
			return false
		}
		switch x := n.(type) {
		case *syntax.IndexExpr:
			if id, isID := x.X.(*syntax.Ident); isID && id.Name == name {
				if lit, isLit := x.Y.(*syntax.Literal); isLit && lit.Token == syntax.STRING {
					k, _ := lit.Value.(string)
					for _, have := range keys {
						if have == k {
							return false
						}
					}
					keys = append(keys, k)
					return false // do not visit the Ident below
				}
				ok = false
				return false
			}
		case *syntax.Ident:
			if x.Name == name {
				ok = false
			}
		}
		return true
	})
	if !ok || len(keys) == 0 || len(keys) > maxProjectedKeys {
		return nil, false
	}
	return keys, true
}

// ItemValue converts an input item to the Starlark value bound to the
// program's first argument. For expressions that only index the item with
// literal keys, only those members of a JSON object are decoded, into a dict
// that is reused for the next item: such an expression cannot retain the
// dict itself, only the values of its members.
func (r *Runner) ItemValue(it stream.Item, kind stream.Kind) (sl.Value, error) {
	if r.keys != nil && kind != stream.Text && kind != stream.Binary && kind != stream.Batches {
		if r.scratch == nil {
			r.scratch = sl.NewDict(len(r.keys))
		} else if err := r.scratch.Clear(); err != nil {
			r.scratch = sl.NewDict(len(r.keys))
		}
		if ok, err := decodeProjected(it.Bytes(), r.keys, r.scratch); ok || err != nil {
			return r.scratch, err
		}
	}
	return ItemValue(it, kind)
}

// decodeProjected decodes the members named in keys of the JSON object b.
// ok is false when b is not an object (the caller decodes it fully).
func decodeProjected(b []byte, keys []string, dict *sl.Dict) (ok bool, err error) {
	d := decoder{b: b}
	d.ws()
	if d.i >= len(b) || b[d.i] != '{' {
		return false, nil
	}
	d.i++
	d.ws()
	if d.i < len(b) && b[d.i] == '}' {
		return true, nil
	}
	for {
		d.ws()
		if d.i >= len(b) || b[d.i] != '"' {
			return true, d.fail("expected object key")
		}
		ks := d.i
		end := skipJSONString(b, d.i)
		if end < 0 {
			return true, d.fail("unterminated string")
		}
		raw := b[ks+1 : end-1]
		want := ""
		found := false
		if bytes.IndexByte(raw, '\\') < 0 {
			for _, k := range keys {
				if len(k) == len(raw) && string(raw) == k {
					want, found = k, true
					break
				}
			}
			d.i = end
		} else {
			k, err := d.str()
			if err != nil {
				return true, err
			}
			for _, kk := range keys {
				if kk == k {
					want, found = kk, true
					break
				}
			}
		}
		d.ws()
		if d.i >= len(b) || b[d.i] != ':' {
			return true, d.fail("expected ':'")
		}
		d.i++
		if found {
			val, err := d.value(1)
			if err != nil {
				return true, err
			}
			if err := dict.SetKey(sl.String(want), val); err != nil {
				return true, d.fail(err.Error())
			}
		} else {
			d.ws()
			next := skipJSONValue(b, d.i)
			if next < 0 {
				return true, d.fail("invalid value")
			}
			d.i = next
		}
		d.ws()
		if d.i >= len(b) {
			return true, d.fail("unexpected end")
		}
		switch b[d.i] {
		case ',':
			d.i++
			continue
		case '}':
			d.i++
			d.ws()
			if d.i != len(b) {
				return true, d.fail("trailing data")
			}
			return true, nil
		}
		return true, d.fail("expected ',' or '}'")
	}
}

// skipJSONString returns the index after the string starting at b[i] == '"',
// or -1.
func skipJSONString(b []byte, i int) int {
	for i++; i < len(b); i++ {
		switch b[i] {
		case '\\':
			i++
		case '"':
			return i + 1
		}
	}
	return -1
}

// skipJSONValue returns the index after the JSON value starting at b[i], or
// -1. It does not validate the value it skips.
func skipJSONValue(b []byte, i int) int {
	if i >= len(b) {
		return -1
	}
	switch b[i] {
	case '"':
		return skipJSONString(b, i)
	case '{', '[':
		depth := 0
		for i < len(b) {
			switch b[i] {
			case '"':
				if i = skipJSONString(b, i); i < 0 {
					return -1
				}
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return i + 1
				}
			}
			i++
		}
		return -1
	}
	start := i
	for i < len(b) {
		switch b[i] {
		case ',', '}', ']', ' ', '\t', '\n', '\r':
			if i == start {
				return -1
			}
			return i
		}
		i++
	}
	if i == start {
		return -1
	}
	return i
}
