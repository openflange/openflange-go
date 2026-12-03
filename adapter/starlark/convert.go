package starlark

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"unicode/utf8"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/stream"
	sl "go.starlark.net/starlark"
)

// ItemValue converts an item to a Starlark value according to the port kind:
// JSON for records/values/windows (objects become insertion-ordered dicts,
// integer literals become arbitrary-precision ints, other numbers floats),
// a string for text and bytes for binary/batches.
func ItemValue(it stream.Item, kind stream.Kind) (sl.Value, error) {
	switch kind {
	case stream.Text:
		return sl.String(it.Bytes()), nil
	case stream.Binary, stream.Batches:
		return sl.Bytes(it.Bytes()), nil
	}
	return DecodeJSON(it.Bytes())
}

// DecodeJSON converts one JSON value to a Starlark value without going
// through Go maps (key order is preserved).
func DecodeJSON(b []byte) (sl.Value, error) {
	d := decoder{b: b}
	v, err := d.value(0)
	if err != nil {
		return nil, err
	}
	d.ws()
	if d.i != len(d.b) {
		return nil, d.fail("trailing data")
	}
	return v, nil
}

type decoder struct {
	b []byte
	i int
}

func (d *decoder) fail(msg string) error {
	return errs.New(errs.Format, "invalid JSON at offset %d: %s", d.i, msg)
}

func (d *decoder) ws() {
	for d.i < len(d.b) {
		switch d.b[d.i] {
		case ' ', '\t', '\n', '\r':
			d.i++
		default:
			return
		}
	}
}

func (d *decoder) lit(s string, v sl.Value) (sl.Value, error) {
	if len(d.b)-d.i >= len(s) && string(d.b[d.i:d.i+len(s)]) == s {
		d.i += len(s)
		return v, nil
	}
	return nil, d.fail("unexpected token")
}

func (d *decoder) value(depth int) (sl.Value, error) {
	if depth > 512 {
		return nil, d.fail("nesting too deep")
	}
	d.ws()
	if d.i >= len(d.b) {
		return nil, d.fail("unexpected end")
	}
	switch c := d.b[d.i]; c {
	case '{':
		d.i++
		dict := sl.NewDict(8)
		d.ws()
		if d.i < len(d.b) && d.b[d.i] == '}' {
			d.i++
			return dict, nil
		}
		for {
			d.ws()
			if d.i >= len(d.b) || d.b[d.i] != '"' {
				return nil, d.fail("expected object key")
			}
			k, err := d.str()
			if err != nil {
				return nil, err
			}
			d.ws()
			if d.i >= len(d.b) || d.b[d.i] != ':' {
				return nil, d.fail("expected ':'")
			}
			d.i++
			v, err := d.value(depth + 1)
			if err != nil {
				return nil, err
			}
			if err := dict.SetKey(sl.String(k), v); err != nil {
				return nil, d.fail(err.Error())
			}
			d.ws()
			if d.i >= len(d.b) {
				return nil, d.fail("unexpected end")
			}
			if d.b[d.i] == ',' {
				d.i++
				continue
			}
			if d.b[d.i] == '}' {
				d.i++
				return dict, nil
			}
			return nil, d.fail("expected ',' or '}'")
		}
	case '[':
		d.i++
		var elems []sl.Value
		d.ws()
		if d.i < len(d.b) && d.b[d.i] == ']' {
			d.i++
			return sl.NewList(nil), nil
		}
		for {
			v, err := d.value(depth + 1)
			if err != nil {
				return nil, err
			}
			elems = append(elems, v)
			d.ws()
			if d.i >= len(d.b) {
				return nil, d.fail("unexpected end")
			}
			if d.b[d.i] == ',' {
				d.i++
				continue
			}
			if d.b[d.i] == ']' {
				d.i++
				return sl.NewList(elems), nil
			}
			return nil, d.fail("expected ',' or ']'")
		}
	case '"':
		s, err := d.str()
		if err != nil {
			return nil, err
		}
		return sl.String(s), nil
	case 't':
		return d.lit("true", sl.True)
	case 'f':
		return d.lit("false", sl.False)
	case 'n':
		return d.lit("null", sl.None)
	default:
		if c == '-' || (c >= '0' && c <= '9') {
			return d.num()
		}
	}
	return nil, d.fail("unexpected character")
}

func (d *decoder) str() (string, error) {
	start := d.i
	d.i++
	esc := false
	for d.i < len(d.b) {
		c := d.b[d.i]
		if c == '\\' {
			esc = true
			d.i += 2
			continue
		}
		if c == '"' {
			d.i++
			if !esc {
				return string(d.b[start+1 : d.i-1]), nil
			}
			var s string
			if err := json.Unmarshal(d.b[start:d.i], &s); err != nil {
				return "", d.fail("invalid string")
			}
			return s, nil
		}
		d.i++
	}
	return "", d.fail("unterminated string")
}

func (d *decoder) num() (sl.Value, error) {
	start := d.i
	isFloat := false
	for d.i < len(d.b) {
		c := d.b[d.i]
		if c == '.' || c == 'e' || c == 'E' {
			isFloat = true
		} else if !(c == '-' || c == '+' || (c >= '0' && c <= '9')) {
			break
		}
		d.i++
	}
	lit := string(d.b[start:d.i])
	if !isFloat && lit != "-0" {
		if len(lit) <= 18 {
			n, err := strconv.ParseInt(lit, 10, 64)
			if err != nil {
				return nil, d.fail("invalid number")
			}
			return sl.MakeInt64(n), nil
		}
		bi, ok := new(big.Int).SetString(lit, 10)
		if !ok {
			return nil, d.fail("invalid number")
		}
		return sl.MakeBigInt(bi), nil
	}
	f, err := strconv.ParseFloat(lit, 64)
	if err != nil && !math.IsInf(f, 0) {
		return nil, d.fail("invalid number")
	}
	// A literal beyond the float64 range is ±infinity inside Starlark. Items
	// passed through unchanged keep their original bytes; writing the
	// infinite value back out fails (non-finite floats are not JSON).
	return sl.Float(f), nil
}

// AppendJSON appends the JSON encoding of a Starlark value. None, bool, int,
// float (finite), string, list, tuple and dict (string keys, insertion order)
// are supported.
func AppendJSON(dst []byte, v sl.Value) ([]byte, error) {
	return appendJSON(dst, v, 0)
}

func appendJSON(dst []byte, v sl.Value, depth int) ([]byte, error) {
	if depth > 512 {
		return dst, errs.New(errs.Runtime, "value is nested too deeply (or cyclic) to encode as JSON")
	}
	switch t := v.(type) {
	case sl.NoneType:
		return append(dst, "null"...), nil
	case sl.Bool:
		if t {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case sl.Int:
		if i, ok := t.Int64(); ok {
			return strconv.AppendInt(dst, i, 10), nil
		}
		return append(dst, t.String()...), nil
	case sl.Float:
		f := float64(t)
		if math.IsInf(f, 0) || math.IsNaN(f) {
			return dst, errs.New(errs.Runtime, "cannot encode non-finite number %v as JSON", f)
		}
		abs := math.Abs(f)
		format := byte('f')
		if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
			format = 'e'
		}
		dst = strconv.AppendFloat(dst, f, format, -1, 64)
		if format == 'e' {
			if n := len(dst); n >= 4 && dst[n-4] == 'e' && dst[n-3] == '-' && dst[n-2] == '0' {
				dst[n-2] = dst[n-1]
				dst = dst[:n-1]
			}
		}
		return dst, nil
	case sl.String:
		return AppendJSONString(dst, string(t)), nil
	case *sl.List:
		dst = append(dst, '[')
		var err error
		for i := 0; i < t.Len(); i++ {
			if i > 0 {
				dst = append(dst, ',')
			}
			if dst, err = appendJSON(dst, t.Index(i), depth+1); err != nil {
				return dst, err
			}
		}
		return append(dst, ']'), nil
	case sl.Tuple:
		dst = append(dst, '[')
		var err error
		for i, e := range t {
			if i > 0 {
				dst = append(dst, ',')
			}
			if dst, err = appendJSON(dst, e, depth+1); err != nil {
				return dst, err
			}
		}
		return append(dst, ']'), nil
	case *sl.Dict:
		dst = append(dst, '{')
		var err error
		for i, kv := range t.Items() {
			k, ok := kv[0].(sl.String)
			if !ok {
				return dst, errs.New(errs.Runtime, "cannot encode dict with non-string key %s as JSON", kv[0].String())
			}
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = AppendJSONString(dst, string(k))
			dst = append(dst, ':')
			if dst, err = appendJSON(dst, kv[1], depth+1); err != nil {
				return dst, err
			}
		}
		return append(dst, '}'), nil
	}
	return dst, errs.New(errs.Runtime, "cannot encode Starlark value of type %s as JSON", v.Type())
}

const hexDigits = "0123456789abcdef"

// AppendJSONString appends s as a JSON string literal (no HTML escaping;
// invalid UTF-8 becomes U+FFFD).
func AppendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			if c >= 0x20 && c != '"' && c != '\\' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch c {
			case '"', '\\':
				dst = append(dst, '\\', c)
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xF])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `�`...)
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

// GoValue converts a Go parameter value (string, bool, int64, float64,
// json.Number, []any, map[string]any, nil) to a Starlark value.
func GoValue(v any) (sl.Value, error) {
	switch t := v.(type) {
	case nil:
		return sl.None, nil
	case bool:
		return sl.Bool(t), nil
	case string:
		return sl.String(t), nil
	case int:
		return sl.MakeInt(t), nil
	case int64:
		return sl.MakeInt64(t), nil
	case float64:
		return sl.Float(t), nil
	case json.Number:
		return DecodeJSON([]byte(t))
	case []any:
		elems := make([]sl.Value, len(t))
		for i, e := range t {
			ev, err := GoValue(e)
			if err != nil {
				return nil, err
			}
			elems[i] = ev
		}
		return sl.NewList(elems), nil
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sortStrings(keys)
		d := sl.NewDict(len(t))
		for _, k := range keys {
			ev, err := GoValue(t[k])
			if err != nil {
				return nil, err
			}
			_ = d.SetKey(sl.String(k), ev)
		}
		return d, nil
	}
	return nil, fmt.Errorf("unsupported parameter value of type %T", v)
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// ToGo converts a Starlark value to the Go parameter value model.
func ToGo(v sl.Value) (any, error) {
	switch t := v.(type) {
	case sl.NoneType:
		return nil, nil
	case sl.Bool:
		return bool(t), nil
	case sl.String:
		return string(t), nil
	case sl.Int:
		if i, ok := t.Int64(); ok {
			return i, nil
		}
		return json.Number(t.String()), nil
	case sl.Float:
		return float64(t), nil
	case *sl.List:
		out := make([]any, t.Len())
		for i := range out {
			e, err := ToGo(t.Index(i))
			if err != nil {
				return nil, err
			}
			out[i] = e
		}
		return out, nil
	case sl.Tuple:
		out := make([]any, len(t))
		for i, e := range t {
			g, err := ToGo(e)
			if err != nil {
				return nil, err
			}
			out[i] = g
		}
		return out, nil
	case *sl.Dict:
		out := make(map[string]any, t.Len())
		for _, kv := range t.Items() {
			k, ok := kv[0].(sl.String)
			if !ok {
				return nil, fmt.Errorf("dict key %s is not a string", kv[0].String())
			}
			g, err := ToGo(kv[1])
			if err != nil {
				return nil, err
			}
			out[string(k)] = g
		}
		return out, nil
	}
	return nil, fmt.Errorf("unsupported Starlark value of type %s", v.Type())
}
