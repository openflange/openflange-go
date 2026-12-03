package std

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/stream"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

func init() {
	register("validate-schema", &pipe{check: checkValidate, run: runValidate})
}

// noLoader refuses every external `$ref`: schemas are untrusted input and
// must not make the runner read files or fetch URLs.
type noLoader struct{}

func (noLoader) Load(url string) (any, error) {
	return nil, errors.New("external schema references are not allowed: " + url)
}

// CompileJSONSchema compiles a JSON Schema (dialect 2020-12 unless `$schema`
// says otherwise) given as generic Go values. External references are
// refused.
func CompileJSONSchema(schema any) (*jsonschema.Schema, error) {
	raw, err := json.Marshal(schema)
	if err != nil {
		return nil, errs.New(errs.Param, "schema cannot be encoded as JSON: %v", err)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, errs.New(errs.Param, "schema is not valid JSON: %v", err)
	}
	c := jsonschema.NewCompiler()
	c.UseLoader(noLoader{})
	const loc = "urn:openflange:schema"
	if err := c.AddResource(loc, doc); err != nil {
		return nil, errs.New(errs.Param, "invalid JSON Schema: %s", oneLine(err))
	}
	sch, err := c.Compile(loc)
	if err != nil {
		return nil, errs.New(errs.Param, "invalid JSON Schema: %s", oneLine(err))
	}
	return sch, nil
}

func oneLine(err error) string {
	s := strings.Join(strings.Fields(err.Error()), " ")
	return strings.ReplaceAll(s, "urn:openflange:schema#", "#")
}

var pointerEscape = strings.NewReplacer("~", "~0", "/", "~1")

var english = message.NewPrinter(language.English)

// SchemaError is one violation: a JSON Pointer into the item and a message.
type SchemaError struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

// SchemaErrors validates one JSON item and returns the violations sorted by
// path, empty when the item is valid.
func SchemaErrors(sch *jsonschema.Schema, it stream.Item) []SchemaError {
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(it.Bytes()))
	if err != nil {
		return []SchemaError{{"", "not valid JSON"}}
	}
	verr := sch.Validate(v)
	if verr == nil {
		return nil
	}
	var ve *jsonschema.ValidationError
	if !errors.As(verr, &ve) {
		return []SchemaError{{"", verr.Error()}}
	}
	var out []SchemaError
	var walk func(e *jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		if len(e.Causes) == 0 {
			var ptr strings.Builder
			for _, tok := range e.InstanceLocation {
				ptr.WriteByte('/')
				ptr.WriteString(pointerEscape.Replace(tok))
			}
			out = append(out, SchemaError{ptr.String(), e.ErrorKind.LocalizedString(english)})
			return
		}
		for _, c := range e.Causes {
			walk(c)
		}
	}
	walk(ve)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

func checkValidate(ctx context.Context, n *adapter.Node) error {
	schema, ok := n.Params["schema"]
	if !ok || schema == nil {
		return errs.New(errs.Param, "parameter \"schema\" must be a JSON Schema object")
	}
	switch schema.(type) {
	case map[string]any, bool:
	default:
		return errs.New(errs.Param, "parameter \"schema\" must be a JSON Schema object")
	}
	sch, err := CompileJSONSchema(schema)
	if err != nil {
		return err
	}
	n.Prepared = sch
	return nil
}

// std:validate-schema — valid items pass unchanged to `valid`; invalid items
// go to `rejected` wrapped as {item, errors}, or fail the run when `rejected`
// is not connected.
func runValidate(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	sch, err := prepared[*jsonschema.Schema](ctx, n, checkValidate)
	if err != nil {
		return err
	}
	valid, rej := nio.Out("valid"), nio.Out("rejected")
	wantRej := nio.Enabled("rejected")
	var ordinal int64
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		ok := make([]stream.Item, 0, b.Len())
		var bad []stream.Item
		for _, it := range b.All() {
			ordinal++
			problems := SchemaErrors(sch, it)
			if len(problems) == 0 {
				ok = append(ok, it)
				continue
			}
			if !wantRej {
				return errs.New(errs.Runtime, "item %d does not match the schema: %s: %s", ordinal, orRoot(problems[0].Path), problems[0].Message).
					WithDetail("errors", problems).
					WithHint("connect the output `rejected` to receive invalid items as data instead of failing")
			}
			bad = append(bad, stream.Object([]stream.Field{{Name: "item", Value: it}, {Name: "errors", Value: stream.MustMarshal(problems)}}))
		}
		if err := valid.Write(ctx, stream.NewBatch(ok)); err != nil {
			return err
		}
		if len(bad) > 0 {
			return rej.Write(ctx, stream.NewBatch(bad))
		}
		return nil
	})
}

func orRoot(p string) string {
	if p == "" {
		return "(root)"
	}
	return p
}
