package manifest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safeyaml"
	"github.com/openflange/openflange-go/internal/semver"
	"github.com/openflange/openflange-go/stream"
)

// MaxManifestSize bounds a manifest file (frontmatter is limited to 1 MiB by
// the safe YAML profile; the body gets the same allowance).
const MaxManifestSize = 2 << 20

// ParseOptions tunes Parse.
type ParseOptions struct {
	// File is used in error locations.
	File string
	// SkipAttribution disables the E_ATTRIBUTION check (used for definitions
	// that have no Markdown body, e.g. remote HTTP pipe definitions).
	SkipAttribution bool
}

// Parse parses and validates manifest content without touching the file
// system. All problems are returned together as an errs.List.
func Parse(data []byte, o ParseOptions) (*Manifest, error) {
	if len(data) > MaxManifestSize {
		return nil, errs.List{errs.New(errs.Manifest, "manifest is %d bytes; the limit is %d", len(data), MaxManifestSize).At(o.File, 0, 0)}
	}
	if !utf8.Valid(data) {
		return nil, errs.List{errs.New(errs.Manifest, "manifest is not valid UTF-8").At(o.File, 0, 0)}
	}
	if bytes.HasPrefix(data, []byte{0xEF, 0xBB, 0xBF}) {
		return nil, errs.List{errs.New(errs.Manifest, "manifest must not start with a byte order mark").At(o.File, 1, 1)}
	}
	front, body, ok := splitFrontmatter(data)
	if !ok {
		return nil, errs.List{errs.New(errs.Manifest, "manifest must start with YAML frontmatter between `---` lines").At(o.File, 1, 1)}
	}
	doc, err := safeyaml.Parse(front, safeyaml.Options{File: o.File, LineOffset: 1})
	if err != nil {
		return nil, errs.Flatten(err, errs.Manifest)
	}
	d := &safeyaml.Decoder{Doc: doc, Code: errs.Manifest}
	root, isMap := doc.Value.(map[string]any)
	if !isMap {
		return nil, errs.List{errs.New(errs.Manifest, "frontmatter must be a YAML mapping").At(o.File, 2, 1)}
	}
	m := decodeManifest(d, root)
	m.Body = string(body)
	m.Raw = data
	m.Path = o.File
	if !o.SkipAttribution && !HasAttribution(m.Body) {
		line := 2 + bytes.Count(front, []byte("\n")) + 1
		d.Errs = append(d.Errs, errs.New(errs.Attribution,
			"the Markdown body must contain a visible hyperlink to %s, for example: Implements the [OpenFlange](%s) specification.",
			AttributionURL, AttributionURL).At(o.File, line, 1))
	}
	if len(d.Errs) > 0 {
		return m, d.Errs
	}
	return m, nil
}

// FromDefinition builds a manifest from its JSON definition form (frontmatter
// as JSON), as served by the HTTP Pipe Protocol. Unknown top-level keys such
// as "revision" are ignored; there is no attribution check.
func FromDefinition(def map[string]any, file string) (*Manifest, error) {
	clean := make(map[string]any, len(def))
	for k, v := range def {
		if k == "revision" {
			continue
		}
		clean[k] = normalizeJSON(v)
	}
	d := &safeyaml.Decoder{Doc: &safeyaml.Doc{File: file}, Code: errs.Manifest}
	m := decodeManifest(d, clean)
	m.Path = file
	if len(d.Errs) > 0 {
		return m, d.Errs
	}
	return m, nil
}

// normalizeJSON converts encoding/json values into the safeyaml value model.
func normalizeJSON(v any) any {
	switch t := v.(type) {
	// plain Go values supplied by API callers
	case int:
		return int64(t)
	case int8:
		return int64(t)
	case int16:
		return int64(t)
	case int32:
		return int64(t)
	case uint8:
		return int64(t)
	case uint16:
		return int64(t)
	case uint32:
		return int64(t)
	case uint:
		if uint64(t) <= math.MaxInt64 {
			return int64(t)
		}
		return json.Number(strconv.FormatUint(uint64(t), 10))
	case uint64:
		if t <= math.MaxInt64 {
			return int64(t)
		}
		return json.Number(strconv.FormatUint(t, 10))
	case float32:
		return normalizeJSON(float64(t))
	case []string:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = e
		}
		return out
	case float64:
		if t == math.Trunc(t) && math.Abs(t) < 1<<53 {
			return int64(t)
		}
		return t
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i
		}
		if f, err := t.Float64(); err == nil && strings.ContainsAny(string(t), ".eE") {
			return f
		}
		return t
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = normalizeJSON(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = normalizeJSON(e)
		}
		return out
	}
	return v
}

func splitFrontmatter(data []byte) (front, body []byte, ok bool) {
	rest, found := bytes.CutPrefix(data, []byte("---\n"))
	if !found {
		rest, found = bytes.CutPrefix(data, []byte("---\r\n"))
		if !found {
			return nil, nil, false
		}
	}
	off := 0
	for off <= len(rest) {
		end := bytes.IndexByte(rest[off:], '\n')
		var line []byte
		if end < 0 {
			line = rest[off:]
		} else {
			line = rest[off : off+end]
		}
		if t := strings.TrimRight(string(line), " \t\r"); t == "---" {
			if end < 0 {
				return rest[:off], nil, true
			}
			return rest[:off], rest[off+end+1:], true
		}
		if end < 0 {
			break
		}
		off += end + 1
	}
	return nil, nil, false
}

var topKeys = []string{"spec", "id", "version", "title", "description", "license", "keywords", "maturity", "scope",
	"requires", "cardinality", "deterministic", "batch", "inputs", "outputs", "parameters", "implementation", "permissions"}

func oneOf(s string, opts ...string) bool {
	for _, o := range opts {
		if s == o {
			return true
		}
	}
	return false
}

func decodeManifest(d *safeyaml.Decoder, root map[string]any) *Manifest {
	m := &Manifest{}
	d.Known(root, "", true, topKeys...)
	for k, v := range root {
		if strings.HasPrefix(k, "x-") {
			if m.Extensions == nil {
				m.Extensions = map[string]any{}
			}
			m.Extensions[k] = v
		}
	}
	m.Spec = d.ReqStr(root, "", "spec")
	if m.Spec != "" && m.Spec != Spec {
		d.Errf(errs.Manifest, "spec", "unsupported spec %q; this implementation supports %q", m.Spec, Spec)
	}
	m.ID = d.ReqStr(root, "", "id")
	if m.ID != "" && !ValidID(m.ID) {
		d.Errf(errs.Manifest, "id", "invalid id %q: use lower-case letters, digits and hyphens (max 64, not starting with a hyphen)", m.ID)
	}
	if v, ok := root["version"]; ok && v != nil {
		if _, isStr := v.(string); !isStr {
			d.Errf(errs.Manifest, "version", "version must be a quoted SemVer string such as \"0.1.0\", got %s", safeyaml.TypeName(v))
		} else if m.Version = v.(string); !semver.Valid(m.Version) {
			d.Errf(errs.Manifest, "version", "invalid version %q: expected SemVer 2.0 such as 0.1.0", m.Version)
		}
	} else {
		d.Errf(errs.Manifest, "", "missing required key %q", "version")
	}
	m.Title = d.Str(root, "", "title")
	m.Description = d.Str(root, "", "description")
	m.License = d.Str(root, "", "license")
	m.Keywords = d.StrList(root, "", "keywords")
	m.Maturity = d.Str(root, "", "maturity")
	if m.Maturity != "" && !oneOf(m.Maturity, "proposed", "experimental", "stable", "deprecated") {
		d.Errf(errs.Manifest, "maturity", "invalid maturity %q: expected proposed, experimental, stable or deprecated", m.Maturity)
	}
	m.Scope = d.Str(root, "", "scope")
	if m.Scope == "" {
		m.Scope = "record"
	} else if !oneOf(m.Scope, "record", "window", "dataset") {
		d.Errf(errs.Manifest, "scope", "invalid scope %q: expected record, window or dataset", m.Scope)
	}
	m.Requires = d.StrList(root, "", "requires")
	m.Cardinality = d.Str(root, "", "cardinality")
	if m.Cardinality == "" {
		m.Cardinality = CardinalityAny
	} else if !oneOf(m.Cardinality, CardinalityAny, CardinalityOneToOne) {
		d.Errf(errs.Manifest, "cardinality", "invalid cardinality %q: expected one-to-one or any", m.Cardinality)
	}
	m.Deterministic = d.Bool(root, "", "deterministic", false)
	m.Inputs, m.InputOrder = decodePorts(d, root, "inputs", true)
	m.Outputs, m.OutputOrder = decodePorts(d, root, "outputs", false)
	if m.Cardinality == CardinalityOneToOne && (len(m.Inputs) != 1 || len(m.Outputs) != 1) {
		d.Errf(errs.Manifest, "cardinality", "cardinality one-to-one needs exactly one input and one output (found %d and %d)", len(m.Inputs), len(m.Outputs))
	}
	if len(m.Inputs) == 0 && len(m.Outputs) == 0 {
		d.Errf(errs.Manifest, "", "a pipe needs at least one input or one output")
	}
	m.Batch = decodeBatch(d, root)
	m.Parameters, m.ParameterOrder = decodeParameters(d, root["parameters"], "parameters")
	if iv, ok := root["implementation"]; !ok || iv == nil {
		d.Errf(errs.Manifest, "", "missing required key %q", "implementation")
	} else {
		m.Implementation = decodeImplementation(d, iv, m)
	}
	checkBatch(d, m)
	m.Permissions = decodePermissions(d, root["permissions"], "permissions")
	return m
}

func decodePorts(d *safeyaml.Decoder, root map[string]any, key string, input bool) (map[string]*Port, []string) {
	v, ok := root[key]
	if !ok || v == nil {
		return nil, nil
	}
	pm := d.Map(v, key)
	ports := make(map[string]*Port, len(pm))
	order := d.Doc.Keys(key)
	if len(order) != len(pm) {
		order = sortedKeys(pm)
	}
	for _, name := range order {
		path := safeyaml.Join(key, name)
		if !ValidPortName(name) {
			d.Errf(errs.Manifest, path, "invalid port name %q: start with a letter, then letters, digits or underscores (max 64)", name)
		}
		p := &Port{Name: name, Required: true}
		ports[name] = p
		pv := pm[name]
		if pv == nil {
			p.Kind = stream.Records
			continue
		}
		m := d.Map(pv, path)
		d.Known(m, path, true, "kind", "required", "variadic", "description", "schema", "mediaTypes")
		p.Required = d.Bool(m, path, "required", true)
		p.Variadic = d.Bool(m, path, "variadic", false)
		if p.Variadic && !input {
			d.Errf(errs.Manifest, safeyaml.Join(path, "variadic"), "only inputs can be variadic")
		}
		p.Description = d.Str(m, path, "description")
		if sv, ok := m["schema"]; ok && sv != nil {
			p.Schema = decodeSchema(d, sv, safeyaml.Join(path, "schema"))
		}
		p.Kind = stream.Kind(d.Str(m, path, "kind"))
		if p.Kind == "" {
			p.Kind = stream.Records
			if p.Schema != nil && p.Schema.Format == SchemaJSON {
				if def, ok := p.Schema.Definition.(map[string]any); ok {
					if t, ok := def["type"].(string); ok && oneOf(t, "string", "number", "integer", "boolean", "null") {
						p.Kind = stream.Values
					}
				}
			}
		} else if !p.Kind.Valid() {
			d.Errf(errs.Manifest, safeyaml.Join(path, "kind"), "invalid port kind %q: expected records, values, batches, windows, text or binary", p.Kind)
		}
		p.MediaTypes = d.StrList(m, path, "mediaTypes")
		for i, mt := range p.MediaTypes {
			if _, err := stream.NormalizeMediaType(mt); err != nil {
				d.Errf(errs.Media, safeyaml.Index(safeyaml.Join(path, "mediaTypes"), i), "invalid media type %q", mt)
			}
		}
	}
	return ports, order
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

func decodeSchema(d *safeyaml.Decoder, v any, path string) *Schema {
	m := d.Map(v, path)
	d.Known(m, path, false, "format", "definition", "path")
	s := &Schema{Format: d.ReqStr(m, path, "format"), Path: d.Str(m, path, "path")}
	if s.Format != "" && s.Format != SchemaJSON && s.Format != SchemaArrow && !strings.HasPrefix(s.Format, "x-") {
		d.Errf(errs.Manifest, safeyaml.Join(path, "format"), "unknown schema format %q: expected json-schema, arrow or an x-<vendor> format", s.Format)
	}
	def, hasDef := m["definition"]
	switch {
	case hasDef && s.Path != "":
		d.Errf(errs.Manifest, path, "schema takes either `definition` or `path`, not both")
	case !hasDef && s.Path == "":
		d.Errf(errs.Manifest, path, "schema needs `definition` (inline) or `path` (relative file)")
	case hasDef:
		s.Definition = def
		validateSchemaShape(d, s, path)
	}
	return s
}

func validateSchemaShape(d *safeyaml.Decoder, s *Schema, path string) {
	dp := safeyaml.Join(path, "definition")
	switch s.Format {
	case SchemaJSON:
		switch s.Definition.(type) {
		case map[string]any, bool:
		default:
			d.Errf(errs.Manifest, dp, "a json-schema definition must be an object or boolean")
		}
	case SchemaArrow:
		if _, err := ParseArrowSchema(s.Definition); err != nil {
			d.Errf(errs.Manifest, dp, "%s", errs.As(err, errs.Manifest).Message)
		}
	}
}

// ArrowField is one field of an Arrow schema in its JSON form.
type ArrowField struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
}

// ParseArrowSchema decodes the JSON form `{fields: [{name, type, nullable}]}`.
func ParseArrowSchema(def any) ([]ArrowField, error) {
	m, ok := def.(map[string]any)
	if !ok {
		return nil, errs.New(errs.Manifest, "an arrow schema definition must be an object with `fields`")
	}
	list, ok := m["fields"].([]any)
	if !ok {
		return nil, errs.New(errs.Manifest, "an arrow schema definition needs a `fields` list")
	}
	var out []ArrowField
	seen := map[string]bool{}
	for i, f := range list {
		fm, ok := f.(map[string]any)
		if !ok {
			return nil, errs.New(errs.Manifest, "arrow field %d must be an object", i)
		}
		name, _ := fm["name"].(string)
		typ, _ := fm["type"].(string)
		if name == "" || typ == "" {
			return nil, errs.New(errs.Manifest, "arrow field %d needs `name` and `type`", i)
		}
		if seen[name] {
			return nil, errs.New(errs.Manifest, "arrow field %q is declared twice", name)
		}
		seen[name] = true
		nullable, _ := fm["nullable"].(bool)
		out = append(out, ArrowField{Name: name, Type: strings.TrimSpace(typ), Nullable: nullable})
	}
	return out, nil
}

func decodeParameters(d *safeyaml.Decoder, v any, path string) (map[string]*Parameter, []string) {
	if v == nil {
		return nil, nil
	}
	pm := d.Map(v, path)
	out := make(map[string]*Parameter, len(pm))
	order := d.Doc.Keys(path)
	if len(order) != len(pm) {
		order = sortedKeys(pm)
	}
	for _, name := range order {
		pp := safeyaml.Join(path, name)
		if !ValidPortName(name) {
			d.Errf(errs.Manifest, pp, "invalid parameter name %q: start with a letter, then letters, digits or underscores (max 64)", name)
		}
		m := d.Map(pm[name], pp)
		d.Known(m, pp, true, "type", "default", "required", "description", "enum", "minimum", "maximum", "minLength", "maxLength", "pattern")
		p := &Parameter{Name: name, Type: d.Str(m, pp, "type"), Required: d.Bool(m, pp, "required", false), Description: d.Str(m, pp, "description")}
		out[name] = p
		if p.Type == "" {
			d.Errf(errs.Manifest, pp, "parameter %q needs a `type` (string, integer, number, boolean, array or object)", name)
			continue
		}
		if !oneOf(p.Type, "string", "integer", "number", "boolean", "array", "object") {
			d.Errf(errs.Manifest, safeyaml.Join(pp, "type"), "invalid parameter type %q: expected string, integer, number, boolean, array or object", p.Type)
			continue
		}
		if ev, ok := m["enum"]; ok && ev != nil {
			if l, ok := ev.([]any); ok && len(l) > 0 {
				p.Enum = l
			} else {
				d.Errf(errs.Manifest, safeyaml.Join(pp, "enum"), "enum must be a non-empty list")
			}
		}
		for _, b := range []struct {
			key string
			dst **int
		}{{"minLength", &p.MinLength}, {"maxLength", &p.MaxLength}} {
			if bv, ok := m[b.key]; ok && bv != nil {
				n, ok := bv.(int64)
				if !ok || n < 0 || p.Type != "string" {
					d.Errf(errs.Manifest, safeyaml.Join(pp, b.key), "%s must be a non-negative integer on a string parameter", b.key)
					continue
				}
				ni := int(n)
				*b.dst = &ni
			}
		}
		if p.MinLength != nil && p.MaxLength != nil && *p.MinLength > *p.MaxLength {
			d.Errf(errs.Manifest, pp, "minLength %d is greater than maxLength %d", *p.MinLength, *p.MaxLength)
		}
		if pat := d.Str(m, pp, "pattern"); pat != "" {
			re, err := regexp.Compile(pat)
			if err != nil || p.Type != "string" {
				d.Errf(errs.Manifest, safeyaml.Join(pp, "pattern"), "pattern must be a valid regular expression (RE2 syntax) on a string parameter")
			} else {
				p.Pattern, p.pattern = pat, re
			}
		}
		for _, b := range []struct {
			key string
			dst **float64
		}{{"minimum", &p.Minimum}, {"maximum", &p.Maximum}} {
			if bv, ok := m[b.key]; ok && bv != nil {
				f, ok := toFloat(bv)
				if !ok {
					d.Errf(errs.Manifest, safeyaml.Join(pp, b.key), "%s must be a number", b.key)
					continue
				}
				*b.dst = &f
			}
		}
		if p.Minimum != nil && p.Maximum != nil && *p.Minimum > *p.Maximum {
			d.Errf(errs.Manifest, pp, "minimum %v is greater than maximum %v", *p.Minimum, *p.Maximum)
		}
		if dv, ok := m["default"]; ok {
			p.HasDefault = true
			nv, err := p.Check(dv)
			if err != nil {
				d.Errf(errs.Manifest, safeyaml.Join(pp, "default"), "default of parameter %q is invalid: %s", name, err.Message)
			} else {
				p.Default = nv
			}
		}
	}
	envNames := map[string]string{}
	for _, name := range order {
		en := ParamEnvName(name)
		if other, dup := envNames[en]; dup {
			d.Errf(errs.Manifest, safeyaml.Join(path, name), "parameters %q and %q both map to the environment variable OPENFLANGE_PARAM_%s", other, name, en)
		}
		envNames[en] = name
	}
	return out, order
}

// ParamEnvName converts a parameter name to the suffix of its
// OPENFLANGE_PARAM_ environment variable: preserveFirst → PRESERVE_FIRST.
func ParamEnvName(param string) string {
	var b strings.Builder
	rs := []rune(param)
	for i, r := range rs {
		if unicode.IsUpper(r) && i > 0 && rs[i-1] != '_' && (unicode.IsLower(rs[i-1]) || unicode.IsDigit(rs[i-1]) ||
			(i+1 < len(rs) && unicode.IsLower(rs[i+1]))) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String()
}

func toFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case int64:
		return float64(t), true
	case int:
		return float64(t), true
	case float64:
		return t, true
	case json.Number:
		f, err := t.Float64()
		return f, err == nil
	}
	return 0, false
}

// Check validates a value against the parameter declaration and returns the
// normalised value (integer → int64 or json.Number, number → int64/float64).
// The error has code E_PARAM and no location.
func (p *Parameter) Check(v any) (any, *errs.Error) {
	v = normalizeJSON(v)
	bad := func() (any, *errs.Error) {
		return nil, errs.New(errs.Param, "expected %s, got %s", p.Type, safeyaml.TypeName(v))
	}
	switch p.Type {
	case "string":
		if _, ok := v.(string); !ok {
			return bad()
		}
	case "boolean":
		if _, ok := v.(bool); !ok {
			return bad()
		}
	case "integer":
		switch t := v.(type) {
		case int64, json.Number:
		case float64:
			if t != math.Trunc(t) || math.Abs(t) >= 1<<63 {
				return bad()
			}
			v = int64(t)
		default:
			return bad()
		}
	case "number":
		switch v.(type) {
		case int64, float64, json.Number:
		default:
			return bad()
		}
	case "array":
		if _, ok := v.([]any); !ok {
			return bad()
		}
	case "object":
		if _, ok := v.(map[string]any); !ok {
			return bad()
		}
	}
	if f, ok := toFloat(v); ok && (p.Type == "integer" || p.Type == "number") {
		if p.Minimum != nil && f < *p.Minimum {
			return nil, errs.New(errs.Param, "%v is below the minimum %v", v, *p.Minimum)
		}
		if p.Maximum != nil && f > *p.Maximum {
			return nil, errs.New(errs.Param, "%v is above the maximum %v", v, *p.Maximum)
		}
	}
	if str, ok := v.(string); ok && p.Type == "string" {
		n := utf8.RuneCountInString(str)
		if p.MinLength != nil && n < *p.MinLength {
			return nil, errs.New(errs.Param, "%q has %d characters; the minimum length is %d", str, n, *p.MinLength)
		}
		if p.MaxLength != nil && n > *p.MaxLength {
			return nil, errs.New(errs.Param, "%q has %d characters; the maximum length is %d", str, n, *p.MaxLength)
		}
		if p.pattern != nil && !p.pattern.MatchString(str) {
			return nil, errs.New(errs.Param, "%q does not match the pattern %s", str, p.Pattern)
		}
	}
	if len(p.Enum) > 0 {
		vj, _ := json.Marshal(v)
		found := false
		for _, e := range p.Enum {
			ej, _ := json.Marshal(normalizeJSON(e))
			if bytes.Equal(vj, ej) {
				found = true
				break
			}
		}
		if !found {
			ej, _ := json.Marshal(p.Enum)
			return nil, errs.New(errs.Param, "%s is not one of %s", vj, ej)
		}
	}
	return v, nil
}

// ScriptInterpreters maps the `script` sugar languages to their conventional
// interpreter command.
var ScriptInterpreters = map[string][]string{
	"r":      {"Rscript", "--vanilla"},
	"python": {"python3"},
	"node":   {"node"},
}

func decodeImplementation(d *safeyaml.Decoder, v any, mf *Manifest) Implementation {
	const path = "implementation"
	m := d.Map(v, path)
	im := Implementation{Type: d.ReqStr(m, path, "type")}
	need := func(key, val string) {
		if val == "" {
			d.Errf(errs.Manifest, path, "implementation type %q needs `%s`", im.Type, key)
		}
	}
	switch im.Type {
	case "":
	case ImplBuiltin:
		d.Known(m, path, true, "type", "name")
		im.Name = d.Str(m, path, "name")
		need("name", im.Name)
	case ImplExpression:
		d.Known(m, path, true, "type", "language", "expression")
		im.Language = d.Str(m, path, "language")
		im.Expression = d.Str(m, path, "expression")
		need("language", im.Language)
		need("expression", im.Expression)
		if len(mf.Inputs) != 1 || len(mf.Outputs) != 1 {
			d.Errf(errs.Manifest, path, "an expression implementation needs exactly one input and one output (found %d and %d); use a script for more ports", len(mf.Inputs), len(mf.Outputs))
		}
	case ImplScript:
		d.Known(m, path, true, "type", "language", "path", "entrypoint", "usage", "stdin", "stdout")
		for _, key := range []string{"stdin", "stdout"} {
			if _, ok := m[key]; ok {
				d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, safeyaml.Join(path, key), "`%s` is a key of `executable` implementations; a script has no such binding", key).
					WithHint("a script in r, python or node reads its first-declared input on standard input and writes its first-declared output to standard output (pipe specification 8.3): declare that port first, or use `type: executable` with `command`, `stdin` and `stdout`"))
			}
		}
		im.Language = d.Str(m, path, "language")
		im.Usage = d.Bool(m, path, "usage", false)
		if _, sub := ScriptInterpreters[im.Language]; im.Usage && !sub {
			d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, safeyaml.Join(path, "usage"), "`usage: true` is for implementations that run as a process (executable, or script in r, python or node), not for %s scripts", im.Language).
				WithHint("the usage endpoint belongs to the CLI protocol; remove `usage`"))
		}
		im.Path = d.Str(m, path, "path")
		im.Entrypoint = d.Str(m, path, "entrypoint")
		if im.Entrypoint == "" {
			im.Entrypoint = DefaultEntrypoint
			if mf.Batch != nil {
				// batch mode: the script is called once per slice
				im.Entrypoint = DefaultBatchEntrypoint
			}
		}
		need("language", im.Language)
		need("path", im.Path)
	case ImplExecutable:
		d.Known(m, path, true, "type", "command", "stdin", "stdout", "env", "usage")
		im.Usage = d.Bool(m, path, "usage", false)
		im.Command = d.StrList(m, path, "command")
		if len(im.Command) == 0 || im.Command[0] == "" {
			d.Errf(errs.Manifest, path, "implementation type \"executable\" needs a non-empty `command` list (argv; no shell)")
		}
		im.Stdin = d.Str(m, path, "stdin")
		im.Stdout = d.Str(m, path, "stdout")
		if im.Stdin != "" && mf.Inputs[im.Stdin] == nil {
			d.Errf(errs.Manifest, safeyaml.Join(path, "stdin"), "stdin names %q, which is not a declared input", im.Stdin)
		}
		if im.Stdout != "" && mf.Outputs[im.Stdout] == nil {
			d.Errf(errs.Manifest, safeyaml.Join(path, "stdout"), "stdout names %q, which is not a declared output", im.Stdout)
		}
		if ev, ok := m["env"]; ok && ev != nil {
			em := d.Map(ev, safeyaml.Join(path, "env"))
			im.Env = map[string]string{}
			for k, val := range em {
				s, ok := val.(string)
				if !ok {
					d.Errf(errs.Manifest, safeyaml.Join(safeyaml.Join(path, "env"), k), "env values must be strings (quote numbers and booleans)")
					continue
				}
				if strings.HasPrefix(k, "OPENFLANGE_") {
					d.Errf(errs.Reserved, safeyaml.Join(safeyaml.Join(path, "env"), k), "environment names starting with OPENFLANGE_ are reserved for the runner")
					continue
				}
				im.Env[k] = s
			}
		}
	case ImplHTTP:
		d.Known(m, path, true, "type", "url", "pipe")
		im.URL = d.Str(m, path, "url")
		im.Pipe = d.Str(m, path, "pipe")
		if im.Pipe == "" {
			im.Pipe = mf.ID
		}
		need("url", im.URL)
		if im.URL != "" {
			if u, err := url.Parse(im.URL); err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil || u.RawQuery != "" {
				d.Errf(errs.Manifest, safeyaml.Join(path, "url"), "url must be an absolute http(s) URL without credentials or query string")
			}
		}
	case ImplPipeline:
		d.Known(m, path, true, "type", "path")
		im.Path = d.Str(m, path, "path")
		need("path", im.Path)
	case "wasm":
		d.Errf(errs.Unsupported, safeyaml.Join(path, "type"), "implementation type \"wasm\" is reserved and not supported in v0.1")
	default:
		d.Errf(errs.Unsupported, safeyaml.Join(path, "type"), "unknown implementation type %q: expected builtin, expression, script, executable, http or pipeline", im.Type)
	}
	return im
}

// LoadOptions tunes Load.
type LoadOptions struct {
	// Root is the package root that relative paths may not escape. Default:
	// the manifest's directory.
	Root string
	// SkipAttribution disables the attribution check.
	SkipAttribution bool
}

// Load reads, parses and validates a manifest file, or the manifest of a
// directory (see ManifestPath). In addition to Parse it checks that every
// relative path (schema files, script, pipeline, relative command) is safe,
// exists, and loads schema files into Schema.Definition.
func Load(path string, o LoadOptions) (*Manifest, error) {
	file, err := ManifestPath(path)
	if err != nil {
		return nil, errs.List{errs.As(err, errs.Manifest)}
	}
	data, err := readBounded(file, MaxManifestSize, errs.Manifest)
	if err != nil {
		return nil, errs.List{errs.As(err, errs.Manifest).At(file, 0, 0)}
	}
	m, perr := Parse(data, ParseOptions{File: file, SkipAttribution: o.SkipAttribution})
	if m == nil {
		return nil, perr
	}
	list := errs.Flatten(perr, errs.Manifest)
	m.Path = file
	m.Dir = filepath.Dir(file)
	m.Root = o.Root
	if m.Root == "" {
		m.Root = m.Dir
	}
	at := func(e *errs.Error, yamlPath string) *errs.Error {
		return e.At(file, 0, 0).WithPath(yamlPath)
	}
	checkFile := func(rel, yamlPath string) string {
		p, err := SafeJoin(m.Root, m.Dir, rel)
		if err != nil {
			list = append(list, at(errs.As(err, errs.Path), yamlPath))
			return ""
		}
		if st, err := os.Stat(p); err != nil || st.IsDir() {
			list = append(list, at(errs.New(errs.Manifest, "file %q does not exist (resolved to %s)", rel, p), yamlPath))
			return ""
		}
		return p
	}
	for _, grp := range []struct {
		key   string
		ports map[string]*Port
	}{{"inputs", m.Inputs}, {"outputs", m.Outputs}} {
		for _, name := range sortedKeys(grp.ports) {
			s := grp.ports[name].Schema
			if s == nil || s.Path == "" {
				continue
			}
			yp := grp.key + "." + name + ".schema.path"
			p := checkFile(s.Path, yp)
			if p == "" {
				continue
			}
			raw, err := readBounded(p, safeyaml.MaxSize, errs.Manifest)
			if err != nil {
				list = append(list, at(errs.As(err, errs.Manifest), yp))
				continue
			}
			var def any
			if strings.HasSuffix(p, ".yaml") || strings.HasSuffix(p, ".yml") {
				doc, err := safeyaml.Parse(raw, safeyaml.Options{File: p})
				if err != nil {
					list = append(list, errs.As(err, errs.Manifest))
					continue
				}
				def = doc.Value
			} else {
				dec := json.NewDecoder(bytes.NewReader(raw))
				dec.UseNumber()
				if err := dec.Decode(&def); err != nil {
					list = append(list, errs.New(errs.Manifest, "schema file is not valid JSON: %v", err).At(p, 0, 0))
					continue
				}
				def = normalizeJSON(def)
			}
			s.Definition = def
		}
	}
	for kind, paths := range map[string][]string{"read": m.Permissions.Filesystem.Read, "write": m.Permissions.Filesystem.Write} {
		for i, rel := range paths {
			if rel == Wildcard {
				continue
			}
			if _, err := SafeJoin(m.Root, m.Dir, rel); err != nil {
				list = append(list, at(errs.As(err, errs.Path), fmt.Sprintf("permissions.filesystem.%s[%d]", kind, i)))
			}
		}
	}
	im := &m.Implementation
	switch im.Type {
	case ImplScript, ImplPipeline:
		if im.Path != "" {
			checkFile(im.Path, "implementation.path")
		}
	case ImplExecutable:
		if len(im.Command) > 0 && isRelativeCommand(im.Command[0]) {
			checkFile(im.Command[0], "implementation.command[0]")
		}
	}
	if len(list) > 0 {
		return m, list
	}
	return m, nil
}

// isRelativeCommand reports whether argv[0] is a path relative to the
// manifest (contains a separator) rather than a bare program name looked up
// on PATH.
func isRelativeCommand(c string) bool {
	return !filepath.IsAbs(c) && strings.ContainsAny(c, `/\`)
}

// IsRelativeCommand is the exported form of the rule used for
// `implementation.command[0]`.
func IsRelativeCommand(c string) bool { return isRelativeCommand(c) }

// ResolvePath resolves a manifest-relative path safely (E_PATH on escape).
func (m *Manifest) ResolvePath(rel string) (string, error) {
	root := m.Root
	if root == "" {
		root = m.Dir
	}
	return SafeJoin(root, m.Dir, rel)
}

// Files returns the manifest file plus the implementation files it references
// (script, pipeline file, relative command, schema files), as absolute paths.
// It is the file set covered by the lockfile integrity hash.
func (m *Manifest) Files() []string {
	var out []string
	if m.Path != "" {
		out = append(out, m.Path)
	}
	add := func(rel string) {
		if p, err := m.ResolvePath(rel); err == nil {
			out = append(out, p)
		}
	}
	for _, ports := range []map[string]*Port{m.Inputs, m.Outputs} {
		for _, name := range sortedKeys(ports) {
			if s := ports[name].Schema; s != nil && s.Path != "" {
				add(s.Path)
			}
		}
	}
	im := m.Implementation
	switch im.Type {
	case ImplScript, ImplPipeline:
		if im.Path != "" {
			add(im.Path)
		}
	case ImplExecutable:
		for i, c := range im.Command {
			if i == 0 && !isRelativeCommand(c) {
				continue
			}
			if i > 0 && (strings.HasPrefix(c, "-") || c == "") {
				continue
			}
			if p, err := m.ResolvePath(c); err == nil {
				if st, err := os.Stat(p); err == nil && !st.IsDir() {
					out = append(out, p)
				}
			}
		}
	}
	return out
}

// ParametersFromValue decodes a generic `parameters:` mapping (as found in a
// standalone pipeline file). Errors carry YAML paths relative to the mapping
// and no file position.
func ParametersFromValue(v any, order []string) (map[string]*Parameter, []string, error) {
	doc := &safeyaml.Doc{}
	d := &safeyaml.Decoder{Doc: doc, Code: errs.Manifest}
	params, got := decodeParameters(d, v, "")
	if len(order) == len(params) {
		got = order
	}
	return params, got, d.Errs.Err()
}
