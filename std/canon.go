package std

import (
	"bytes"
	"encoding/json"
	"sort"
	"strconv"
	"strings"

	"github.com/openflange/openflange-go/errs"
)

// canonicalJSON appends a canonical encoding of one JSON value to dst such
// that two values have the same encoding exactly when they are equal as JSON
// values: object members are sorted, numbers are normalised mathematically
// (1, 1.0 and 10e-1 coincide) without going through floating point, strings
// are compared by code point. It is the key equality of std:distinct,
// std:partition and std:window.
func canonicalJSON(dst, raw []byte) ([]byte, error) {
	t := bytes.TrimSpace(raw)
	if len(t) > 0 {
		switch t[0] {
		case '"':
			if bytes.IndexByte(t, '\\') < 0 {
				return append(dst, t...), nil // already canonical
			}
		case 't', 'f', 'n':
			return append(dst, t...), nil
		case '{', '[':
		default:
			return appendCanonNumber(dst, string(t)), nil
		}
	}
	dec := json.NewDecoder(bytes.NewReader(t))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return dst, errs.New(errs.Format, "invalid JSON value")
	}
	return appendCanon(dst, v), nil
}

func appendCanon(dst []byte, v any) []byte {
	switch t := v.(type) {
	case nil:
		return append(dst, "null"...)
	case bool:
		return strconv.AppendBool(dst, t)
	case json.Number:
		return appendCanonNumber(dst, string(t))
	case string:
		return appendCanonString(dst, t)
	case []any:
		dst = append(dst, '[')
		for i, e := range t {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendCanon(dst, e)
		}
		return append(dst, ']')
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		dst = append(dst, '{')
		for i, k := range keys {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendCanonString(dst, k)
			dst = append(dst, ':')
			dst = appendCanon(dst, t[k])
		}
		return append(dst, '}')
	}
	return dst
}

// appendCanonNumber normalises a JSON number literal to
// [-]<digits without leading/trailing zeros>e<exponent>, or 0. No big-number
// arithmetic is needed, so huge exponents are harmless.
func appendCanonNumber(dst []byte, lit string) []byte {
	neg := strings.HasPrefix(lit, "-")
	lit = strings.TrimLeft(lit, "+-")
	exp := 0
	if i := strings.IndexAny(lit, "eE"); i >= 0 {
		e, err := strconv.Atoi(lit[i+1:])
		if err != nil { // exponent beyond int: keep the literal as its own key
			return append(append(dst, '#'), lit...)
		}
		exp, lit = e, lit[:i]
	}
	if i := strings.IndexByte(lit, '.'); i >= 0 {
		exp -= len(lit) - i - 1
		lit = lit[:i] + lit[i+1:]
	}
	lit = strings.TrimLeft(lit, "0")
	trimmed := strings.TrimRight(lit, "0")
	exp += len(lit) - len(trimmed)
	if trimmed == "" {
		return append(dst, '0')
	}
	if neg {
		dst = append(dst, '-')
	}
	dst = append(dst, trimmed...)
	dst = append(dst, 'e')
	return strconv.AppendInt(dst, int64(exp), 10)
}

// appendCanonString writes a string with the only escapes a JSON string
// cannot do without (quote, backslash, C0 controls), so that it coincides
// with the raw bytes of any escape-free JSON string of the same code points.
func appendCanonString(dst []byte, s string) []byte {
	const hex = "0123456789abcdef"
	dst = append(dst, '"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\':
			dst = append(dst, '\\', c)
		case c < 0x20:
			dst = append(dst, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
		default:
			dst = append(dst, c)
		}
	}
	return append(dst, '"')
}
