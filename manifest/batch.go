package manifest

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safeyaml"
)

// FeatureBatch is the feature identifier of batch mode (`requires`,
// capability reports).
const FeatureBatch = "batch"

// Bounds of the batch settings (pipe-v0.1.schema.json).
const (
	MaxBatchItems  = 1_000_000
	MaxBatchWaitMs = 3_600_000
)

// Entry point names of Starlark scripts.
const (
	DefaultEntrypoint      = "process"
	DefaultBatchEntrypoint = "process_batch"
)

// Batch holds the batch-mode settings a pipe declares (pipe/v0.1 section
// 5.7), or the effective settings of a node: the implementation receives its
// single input in slices of at most MaxItems items, which the runner holds
// back for at most MaxWaitMs milliseconds. Batch boundaries are transport
// units and never semantic.
type Batch struct {
	MaxItems  int `json:"maxItems"`
	MaxWaitMs int `json:"maxWaitMs"`
	// Delivery is how a slice reaches an executable: DeliveryLines (one JSON
	// array per stdin line; the default, also when empty) or DeliveryFile
	// (an NDJSON file per slice; cli/v0.1 section 5.2).
	Delivery string `json:"delivery,omitempty"`
}

// String describes the settings for people: "up to 100 items, wait at most
// 1000 ms" (plus the delivery mode when it is not the default).
func (b Batch) String() string {
	s := fmt.Sprintf("up to %d items, ", b.MaxItems)
	if b.MaxWaitMs == 0 {
		s += "no waiting"
	} else {
		s += fmt.Sprintf("wait at most %d ms", b.MaxWaitMs)
	}
	if b.Delivery == DeliveryFile {
		s += ", delivered as files"
	}
	return s
}

// Delivery modes of batch mode for executables.
const (
	DeliveryLines = "lines"
	DeliveryFile  = "file"
)

// File reports whether slices are delivered as files.
func (b *Batch) File() bool { return b != nil && b.Delivery == DeliveryFile }

// Placeholders of per-batch invocation (cli/v0.1 section 5.2).
const (
	PlaceholderBatchInput  = "{batch.input}"
	PlaceholderBatchOutput = "{batch.output}"
)

var batchPlaceholder = regexp.MustCompile(`\{\{|\{batch\.[A-Za-z0-9_.-]*\}`)

// BatchPlaceholders reports which per-batch placeholders a command uses and
// the first placeholder-like token that is not one ("" if none). `{{` is a
// literal brace and hides what follows it.
func BatchPlaceholders(command []string) (input, output bool, unknown string) {
	for _, arg := range command {
		for _, tok := range batchPlaceholder.FindAllString(arg, -1) {
			switch tok {
			case "{{":
			case PlaceholderBatchInput:
				input = true
			case PlaceholderBatchOutput:
				output = true
			default:
				if unknown == "" {
					unknown = tok
				}
			}
		}
	}
	return input, output, unknown
}

// ExpandBatchCommand substitutes the per-batch placeholders in every element
// of argv and turns `{{` into `{`. It is plain string substitution: no shell
// is involved.
func ExpandBatchCommand(argv []string, inputPath, outputPath string) []string {
	out := make([]string, len(argv))
	for i, arg := range argv {
		out[i] = batchPlaceholder.ReplaceAllStringFunc(arg, func(tok string) string {
			switch tok {
			case "{{":
				return "{"
			case PlaceholderBatchInput:
				return inputPath
			case PlaceholderBatchOutput:
				return outputPath
			}
			return tok
		})
	}
	return out
}

// MaxWait returns MaxWaitMs as a duration.
func (b Batch) MaxWait() time.Duration { return time.Duration(b.MaxWaitMs) * time.Millisecond }

// BatchOverride holds consumer-side batch settings (a pipeline node's
// `batch`, a portable test's `batch`). A nil field keeps the declared value.
type BatchOverride struct {
	MaxItems  *int `json:"maxItems,omitempty"`
	MaxWaitMs *int `json:"maxWaitMs,omitempty"`
}

// Tighten applies consumer-side settings to the declared ones. A consumer may
// only tighten: a larger maxItems or maxWaitMs is E_PARAM (the error has no
// location; Path names the offending key).
func (b Batch) Tighten(o *BatchOverride, pipeID string) (Batch, errs.List) {
	return b.TightenFrom(o, pipeID+" declares")
}

// TightenFrom is Tighten with the holder of the current settings spelled
// out: holder completes "…larger than the 100 that <holder>", for example
// `mask-email declares` or `node "mask" sets`.
func (b Batch) TightenFrom(o *BatchOverride, holder string) (Batch, errs.List) {
	eff := b
	if o == nil {
		return eff, nil
	}
	var l errs.List
	if o.MaxItems != nil {
		if *o.MaxItems > b.MaxItems {
			l = append(l, errs.New(errs.Param, "batch.maxItems %d is larger than the %d that %s", *o.MaxItems, b.MaxItems, holder).
				WithPath("maxItems").WithHint("a node may only tighten batch settings: %s maxItems %d", holder, b.MaxItems))
		} else {
			eff.MaxItems = *o.MaxItems
		}
	}
	if o.MaxWaitMs != nil {
		if *o.MaxWaitMs > b.MaxWaitMs {
			l = append(l, errs.New(errs.Param, "batch.maxWaitMs %d is larger than the %d that %s", *o.MaxWaitMs, b.MaxWaitMs, holder).
				WithPath("maxWaitMs").WithHint("a node may only tighten batch settings: %s maxWaitMs %d", holder, b.MaxWaitMs))
		} else {
			eff.MaxWaitMs = *o.MaxWaitMs
		}
	}
	return eff, l
}

// ParseBatchFlag parses the value of the command-line option
// `--batch [<node>=]<maxItems>[,<maxWaitMs>]` (cli/v0.1 section 9.1). node is
// "." (also when the `<node>=` part is omitted) for the target pipe itself,
// otherwise the path of a node as the plan shows it. Either number may be
// left out (`,50` tightens maxWaitMs only) but not both.
func ParseBatchFlag(v string) (node string, o *BatchOverride, err error) {
	bad := func(why string) (string, *BatchOverride, error) {
		return "", nil, fmt.Errorf("--batch expects [<node>=]<maxItems>[,<maxWaitMs>], for example `--batch 100`, `--batch .=100,50` or `--batch tidy=1000`; got %q (%s)", v, why)
	}
	node, val := ".", v
	if i := strings.LastIndexByte(v, '='); i >= 0 {
		node, val = v[:i], v[i+1:]
		if node == "" {
			return bad("the node name is empty; write `.` for the target pipe")
		}
	}
	items, wait, hasWait := strings.Cut(val, ",")
	o = &BatchOverride{}
	num := func(s, key string, min, max int) (*int, string) {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			return nil, key + " must be an integer"
		}
		if n < min || n > max {
			return nil, fmt.Sprintf("%s must be between %d and %d", key, min, max)
		}
		return &n, ""
	}
	var why string
	if strings.TrimSpace(items) != "" {
		if o.MaxItems, why = num(items, "maxItems", 1, MaxBatchItems); why != "" {
			return bad(why)
		}
	}
	if hasWait {
		if o.MaxWaitMs, why = num(wait, "maxWaitMs", 0, MaxBatchWaitMs); why != "" {
			return bad(why)
		}
	}
	if o.MaxItems == nil && o.MaxWaitMs == nil {
		return bad("give maxItems, maxWaitMs or both")
	}
	return node, o, nil
}

func batchInt(d *safeyaml.Decoder, m map[string]any, path, key string, min, max int) (int, bool) {
	v, ok := m[key]
	if !ok || v == nil {
		return 0, false
	}
	n, isInt := int64(0), false
	switch t := v.(type) {
	case int64:
		n, isInt = t, true
	case int:
		n, isInt = int64(t), true
	case float64:
		if t == float64(int64(t)) {
			n, isInt = int64(t), true
		}
	case json.Number:
		if i, err := t.Int64(); err == nil {
			n, isInt = i, true
		}
	}
	kp := safeyaml.Join(path, key)
	if !isInt {
		d.Errf(errs.Manifest, kp, "%s must be an integer, got %s", key, safeyaml.TypeName(v))
		return 0, false
	}
	if n < int64(min) || n > int64(max) {
		d.Errf(errs.Manifest, kp, "%s must be between %d and %d, got %d", key, min, max, n)
		return 0, false
	}
	return int(n), true
}

// decodeBatch decodes a manifest's `batch` mapping; ok is false when the key
// is absent.
func decodeBatch(d *safeyaml.Decoder, root map[string]any) *Batch {
	v, ok := root["batch"]
	if !ok {
		return nil
	}
	const path = "batch"
	if _, isMap := v.(map[string]any); !isMap {
		d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "batch must be a mapping, got %s", safeyaml.TypeName(v)).
			WithHint("for example `batch: {maxItems: 100, maxWaitMs: 1000}`"))
		return nil
	}
	m := d.Map(v, path)
	d.Known(m, path, true, "maxItems", "maxWaitMs", "delivery")
	b := &Batch{}
	if v, has := m["delivery"]; has {
		s, _ := v.(string)
		if s != DeliveryLines && s != DeliveryFile {
			d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, safeyaml.Join(path, "delivery"), "batch.delivery must be `lines` or `file`").
				WithHint("`lines` (the default) writes one JSON array per stdin line; `file` hands the program an NDJSON file per batch"))
		} else {
			b.Delivery = s
		}
	}
	if _, has := m["maxItems"]; !has {
		d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "batch needs `maxItems` (an integer of at least 1)").
			WithHint("there is no minimum size: the implementation receives between 1 and maxItems items per call"))
	}
	b.MaxItems, _ = batchInt(d, m, path, "maxItems", 1, MaxBatchItems)
	b.MaxWaitMs, _ = batchInt(d, m, path, "maxWaitMs", 0, MaxBatchWaitMs)
	return b
}

// checkBatch enforces the structural preconditions of batch mode (pipe/v0.1
// section 5.7). It runs after ports and implementation were decoded.
func checkBatch(d *safeyaml.Decoder, m *Manifest) {
	checkBatchCommand(d, m)
	if m.Batch == nil {
		return
	}
	const path = "batch"
	if len(m.Inputs) != 1 {
		d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "batch mode applies to pipes with exactly one input port in v0.1; %q declares %d", m.ID, len(m.Inputs)).
			WithHint("combine the inputs first (for example with std:merge), or remove `batch`"))
	} else {
		in := m.Inputs[m.InputOrder[0]]
		if in.Variadic {
			d.Errf(errs.Manifest, path, "batch mode cannot be combined with a variadic input (%q)", in.Name)
		}
		if !in.Kind.JSONLines() {
			d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "batch mode slices items: input %q must be of kind records, values or windows, not %s", in.Name, in.Kind).
				WithHint("text, binary and Arrow streams are already delivered in chunks"))
		}
	}
	im := m.Implementation
	subprocess := im.Type == ImplExecutable || (im.Type == ImplScript && im.Language != "starlark")
	if m.Batch.File() && !subprocess {
		d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, safeyaml.Join(path, "delivery"), "batch.delivery `file` is for executable implementations; %q is not one", m.ID).
			WithHint("a Starlark script receives each batch as a list in memory; remove `delivery`"))
	}
	switch m.Implementation.Type {
	case ImplBuiltin:
		d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "a builtin implementation cannot declare batch mode").
			WithHint("batch mode is for executable and script implementations; code inside the runner already reads batches and controls its own reads"))
	case ImplExpression:
		d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "an expression implementation is evaluated per item and cannot declare batch mode").
			WithHint("use `implementation: {type: script, language: starlark, path: ...}` with `def process_batch(items, params)`"))
	case ImplHTTP:
		d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "an http implementation cannot declare batch mode in v0.1").
			WithHint("the HTTP Pipe Protocol has no batch framing: a remote pipe receives a continuous stream and can group it itself; remove `batch`"))
	case ImplPipeline:
		d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, path, "a composite pipe (implementation type pipeline) cannot declare batch mode").
			WithHint("declare `batch` on the pipes used inside the pipeline instead"))
	}
}

// BatchOverrideFromValue decodes consumer-side batch settings as written in a
// pipeline node or a portable test. Errors are E_MANIFEST with Path set to
// the offending key.
func BatchOverrideFromValue(v any) (*BatchOverride, error) {
	d := &safeyaml.Decoder{Doc: &safeyaml.Doc{}, Code: errs.Manifest}
	if _, isMap := v.(map[string]any); !isMap {
		d.Errf(errs.Manifest, "", "batch must be a mapping such as `{maxItems: 16}`, got %s", safeyaml.TypeName(v))
		return nil, d.Errs.Err()
	}
	m := d.Map(v, "")
	d.Known(m, "", true, "maxItems", "maxWaitMs")
	o := &BatchOverride{}
	if n, ok := batchInt(d, m, "", "maxItems", 1, MaxBatchItems); ok {
		o.MaxItems = &n
	}
	if n, ok := batchInt(d, m, "", "maxWaitMs", 0, MaxBatchWaitMs); ok {
		o.MaxWaitMs = &n
	}
	if o.MaxItems == nil && o.MaxWaitMs == nil && len(d.Errs) == 0 {
		d.Errf(errs.Manifest, "", "batch needs at least one of `maxItems` and `maxWaitMs`")
	}
	return o, d.Errs.Err()
}

// checkBatchCommand validates the per-batch placeholders of an executable's
// command (also in a manifest without `batch`, where they are a mistake).
func checkBatchCommand(d *safeyaml.Decoder, m *Manifest) {
	im := m.Implementation
	if im.Type == ImplExecutable {
		in, out, unknown := BatchPlaceholders(im.Command)
		if !in && !out && unknown == "" {
			return
		}
		const cpath = "implementation.command"
		switch {
		case unknown != "":
			e := d.Doc.Errf(errs.Manifest, cpath, "unknown placeholder %s in the command", unknown)
			if near := errs.Nearest(strings.Trim(unknown, "{}"), []string{"batch.input", "batch.output"}); near != "" {
				e = e.WithHint("did you mean {%s}? The placeholders are {batch.input} and {batch.output}; write `{{` for a literal brace", near)
			} else {
				e = e.WithHint("the placeholders are {batch.input} and {batch.output}; write `{{` for a literal brace")
			}
			d.Errs = append(d.Errs, e)
		case (in || out) && !m.Batch.File():
			d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, cpath, "the command uses a {batch.…} placeholder, but the pipe does not declare file delivery").
				WithHint("add `delivery: file` to `batch`: the command is then started once per batch with the paths filled in"))
		case out && !in:
			d.Errs = append(d.Errs, d.Doc.Errf(errs.Manifest, cpath, "the command uses {batch.output} without {batch.input}").
				WithHint("per-batch invocation needs {batch.input}; {batch.output} is optional (without it the batch's output is read from stdout)"))
		}
		if len(im.Command) > 0 {
			if i, o, _ := BatchPlaceholders(im.Command[:1]); i || o {
				d.Errf(errs.Manifest, cpath, "the program name (command[0]) cannot contain a placeholder")
			}
		}
	}
}
