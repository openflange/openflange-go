package safeyaml

import (
	"sort"
	"strings"

	"github.com/openflange/openflange-go/errs"
)

// Decoder helps decode a Doc by hand while collecting located errors.
type Decoder struct {
	Doc  *Doc
	Code errs.Code // code for structural errors
	Errs errs.List
}

// Errf records an error at path.
func (d *Decoder) Errf(code errs.Code, path, format string, args ...any) {
	d.Errs = append(d.Errs, d.Doc.Errf(code, path, format, args...))
}

// Map returns v as a mapping; a missing (nil) value yields an empty map.
func (d *Decoder) Map(v any, path string) map[string]any {
	switch t := v.(type) {
	case nil:
		return map[string]any{}
	case map[string]any:
		return t
	}
	d.Errf(d.Code, path, "expected a mapping, got %s", TypeName(v))
	return map[string]any{}
}

// Known reports unknown keys of m. Keys prefixed "x-" are allowed when allowX.
func (d *Decoder) Known(m map[string]any, path string, allowX bool, keys ...string) {
	var unknown []string
outer:
	for k := range m {
		for _, a := range keys {
			if k == a {
				continue outer
			}
		}
		if allowX && strings.HasPrefix(k, "x-") {
			continue
		}
		unknown = append(unknown, k)
	}
	sort.Strings(unknown)
	for _, k := range unknown {
		e := d.Doc.Errf(d.Code, Join(path, k), "unknown key %q", k)
		if h := errs.DidYouMean(k, keys); h != "" {
			e = e.WithHint("%s", h)
		} else if allowX {
			e = e.WithHint("allowed keys: %s (extensions must be prefixed `x-`)", strings.Join(keys, ", "))
		} else {
			e = e.WithHint("allowed keys: %s", strings.Join(keys, ", "))
		}
		d.Errs = append(d.Errs, e)
	}
}

// Str reads an optional string.
func (d *Decoder) Str(m map[string]any, path, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		d.Errf(d.Code, Join(path, key), "%q must be a string, got %s", key, TypeName(v))
		return ""
	}
	return s
}

// ReqStr reads a required non-empty string.
func (d *Decoder) ReqStr(m map[string]any, path, key string) string {
	if v, ok := m[key]; !ok || v == nil {
		d.Errf(d.Code, path, "missing required key %q", key)
		return ""
	}
	s := d.Str(m, path, key)
	return s
}

// Bool reads an optional boolean with a default.
func (d *Decoder) Bool(m map[string]any, path, key string, def bool) bool {
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	b, ok := v.(bool)
	if !ok {
		d.Errf(d.Code, Join(path, key), "%q must be a boolean, got %s", key, TypeName(v))
		return def
	}
	return b
}

// StrList reads an optional list of strings.
func (d *Decoder) StrList(m map[string]any, path, key string) []string {
	v, ok := m[key]
	if !ok || v == nil {
		return nil
	}
	l, ok := v.([]any)
	if !ok {
		d.Errf(d.Code, Join(path, key), "%q must be a list of strings, got %s", key, TypeName(v))
		return nil
	}
	out := make([]string, 0, len(l))
	for i, e := range l {
		s, ok := e.(string)
		if !ok {
			d.Errf(d.Code, Index(Join(path, key), i), "expected a string, got %s", TypeName(e))
			continue
		}
		out = append(out, s)
	}
	return out
}
