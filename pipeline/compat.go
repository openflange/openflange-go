package pipeline

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// EdgeCheck is the outcome of checking one producer → consumer connection.
type EdgeCheck struct {
	MediaType  string
	Conversion string      // lossless conversion inserted by the planner, "" if none
	Err        *errs.Error // E_SCHEMA or E_MEDIA: demonstrably incompatible
	Warn       *errs.Error // W_SCHEMA: compatibility is uncertain
}

var kindHints = map[[2]stream.Kind]string{
	{stream.Text, stream.Records}:    "insert `std:json-parse` (text → records) or `std:csv-decode`",
	{stream.Text, stream.Values}:     "insert `std:json-parse` (text → values)",
	{stream.Records, stream.Text}:    "insert `std:json-format` or `std:csv-encode` (records → text)",
	{stream.Values, stream.Text}:     "insert `std:json-format` (values → text)",
	{stream.Batches, stream.Records}: "insert `std:arrow-to-ndjson` (explicit conversion; refuses lossy types)",
	{stream.Records, stream.Batches}: "insert `std:ndjson-to-arrow` (explicit conversion; refuses lossy types)",
	{stream.Records, stream.Windows}: "insert `std:window` to group records into windows",
	{stream.Values, stream.Windows}:  "insert `std:window` to group items into windows",
}

// CheckEdge decides whether an output port may feed an input port: kinds
// must agree (records and values are both JSON items; window frames may be
// read as records), a common media type or lossless conversion must exist,
// and the schemas must not be demonstrably incompatible.
func CheckEdge(producer, consumer *manifest.Port) EdgeCheck {
	var r EdgeCheck
	pk, ck := producer.Kind, consumer.Kind
	kindOK := pk == ck ||
		((pk == stream.Records || pk == stream.Values) && (ck == stream.Records || ck == stream.Values)) ||
		(pk == stream.Windows && ck == stream.Records)
	if !kindOK {
		r.Err = errs.New(errs.Schema, "incompatible port kinds: the producer emits `%s` but the consumer expects `%s`", pk, ck)
		if h, ok := kindHints[[2]stream.Kind{pk, ck}]; ok {
			r.Err = r.Err.WithHint("%s", h)
		}
		return r
	}
	mt, conv, ok := stream.Negotiate(producer.Media(), consumer.Media())
	if !ok {
		r.Err = errs.New(errs.Media, "no common media type and no lossless conversion: the producer offers %s, the consumer accepts %s",
			strings.Join(producer.Media(), ", "), strings.Join(consumer.Media(), ", ")).
			WithHint("insert an explicit conversion pipe (e.g. std:csv-decode, std:json-format) or align `mediaTypes`")
		return r
	}
	r.MediaType, r.Conversion = mt, conv
	if conv == stream.ConvWindowsAsRecords {
		return r // frames are opaque records for the consumer; its schema applies to frames
	}
	bad, unsure := SchemaCompat(producer.Schema, consumer.Schema)
	switch {
	case bad != "":
		r.Err = errs.New(errs.Schema, "incompatible schemas: %s", bad)
	case unsure != "":
		r.Warn = errs.New(errs.WarnSchema, "schema compatibility is uncertain: %s", unsure)
	}
	return r
}

// SchemaCompat compares a producer schema with a consumer schema. It returns
// a non-empty `incompatible` when items of the producer can demonstrably
// never satisfy the consumer, a non-empty `uncertain` when compatibility
// cannot be established statically, and two empty strings when it is certain
// (identical schemas or an untyped consumer).
func SchemaCompat(producer, consumer *manifest.Schema) (incompatible, uncertain string) {
	if consumer == nil || consumer.Definition == nil {
		return "", ""
	}
	if producer == nil || producer.Definition == nil {
		return "", "the producer is untyped but the consumer declares a schema"
	}
	if producer.Format != consumer.Format {
		return "", fmt.Sprintf("the producer schema format is %s, the consumer's is %s", producer.Format, consumer.Format)
	}
	if jsonEqual(producer.Definition, consumer.Definition) {
		return "", ""
	}
	switch producer.Format {
	case manifest.SchemaJSON:
		if bad := jsonSchemaConflict(producer.Definition, consumer.Definition, ""); bad != "" {
			return bad, ""
		}
		return "", "the schemas differ and cannot be proven compatible statically"
	case manifest.SchemaArrow:
		pf, err1 := manifest.ParseArrowSchema(producer.Definition)
		cf, err2 := manifest.ParseArrowSchema(consumer.Definition)
		if err1 != nil || err2 != nil {
			return "", "arrow schema could not be read"
		}
		have := map[string]manifest.ArrowField{}
		for _, f := range pf {
			have[f.Name] = f
		}
		for _, f := range cf {
			p, ok := have[f.Name]
			switch {
			case !ok:
				return fmt.Sprintf("the consumer needs field %q, which the producer does not emit", f.Name), ""
			case normArrow(p.Type) != normArrow(f.Type):
				return fmt.Sprintf("field %q is %s on the producer but %s on the consumer", f.Name, p.Type, f.Type), ""
			case p.Nullable && !f.Nullable:
				return fmt.Sprintf("field %q is nullable on the producer but not on the consumer", f.Name), ""
			}
		}
		return "", ""
	}
	return "", "schemas in format " + producer.Format + " are not compared"
}

func normArrow(t string) string { return strings.ToLower(strings.ReplaceAll(t, " ", "")) }

func jsonEqual(a, b any) bool {
	ja, err1 := json.Marshal(a)
	jb, err2 := json.Marshal(b)
	if err1 != nil || err2 != nil {
		return reflect.DeepEqual(a, b)
	}
	return string(ja) == string(jb)
}

// typeSet returns the JSON Schema `type` set of a schema, or nil if absent.
func typeSet(s map[string]any) map[string]bool {
	out := map[string]bool{}
	switch t := s["type"].(type) {
	case string:
		out[t] = true
	case []any:
		for _, e := range t {
			if str, ok := e.(string); ok {
				out[str] = true
			}
		}
	default:
		return nil
	}
	return out
}

// jsonSchemaConflict finds a demonstrable conflict between two JSON Schemas:
// disjoint `type` sets (integer is a subset of number), a property the
// consumer requires that a closed producer object never has, or a conflict in
// a property both describe and the consumer requires.
func jsonSchemaConflict(p, c any, at string) string {
	if cb, ok := c.(bool); ok {
		if !cb {
			return "the consumer schema" + at + " accepts nothing"
		}
		return ""
	}
	if pb, ok := p.(bool); ok && !pb {
		return ""
	}
	pm, ok1 := p.(map[string]any)
	cm, ok2 := c.(map[string]any)
	if !ok1 || !ok2 {
		return ""
	}
	pt, ct := typeSet(pm), typeSet(cm)
	if pt != nil && ct != nil {
		overlap := false
		for t := range pt {
			if ct[t] || (t == "integer" && ct["number"]) || (t == "number" && ct["integer"]) {
				overlap = true
			}
		}
		if !overlap {
			return fmt.Sprintf("the producer emits %s%s but the consumer expects %s", fmtTypes(pt), at, fmtTypes(ct))
		}
	}
	if (pt == nil || pt["object"]) && (ct == nil || ct["object"]) {
		pp, _ := pm["properties"].(map[string]any)
		cp, _ := cm["properties"].(map[string]any)
		closed := pm["additionalProperties"] == false
		req, _ := cm["required"].([]any)
		for _, r := range req {
			name, ok := r.(string)
			if !ok {
				continue
			}
			if _, has := pp[name]; !has && closed && pt != nil {
				return fmt.Sprintf("the consumer requires property %q%s, which the producer never emits", name, at)
			}
			if ps, ok := pp[name]; ok {
				if cs, ok := cp[name]; ok {
					if bad := jsonSchemaConflict(ps, cs, " for property \""+name+"\""+at); bad != "" {
						return bad
					}
				}
			}
		}
	}
	if pt != nil && ct != nil && pt["array"] && ct["array"] && len(pt) == 1 && len(ct) == 1 {
		if pi, ok := pm["items"]; ok {
			if ci, ok := cm["items"]; ok {
				return jsonSchemaConflict(pi, ci, " for array items"+at)
			}
		}
	}
	return ""
}

func fmtTypes(m map[string]bool) string {
	var l []string
	for t := range m {
		l = append(l, t)
	}
	sort.Strings(l)
	return "`" + strings.Join(l, "|") + "`"
}
