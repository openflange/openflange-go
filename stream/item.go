// Package stream contains the OpenFlange data plane: items, immutable
// batches, port kinds and media types, codecs (NDJSON, text, binary, CSV,
// window frames) and bounded pipes with backpressure and cancellation.
//
// An Item on a records/values/windows port is exactly one JSON value kept as
// its original bytes, so number literals (big integers, decimals) survive
// byte-for-byte when an item is passed through. An Item on a text, binary or
// batches port is an opaque chunk of bytes.
package stream

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"unicode/utf8"
	"unsafe"

	"github.com/openflange/openflange-go/errs"
)

// Item is one immutable stream element. The zero Item is an empty chunk.
type Item struct{ b []byte }

// Raw wraps bytes as an Item without copying or validating. The caller must
// not modify b afterwards. Use it for text/binary chunks or JSON that is
// already known to be one valid, single-line value.
func Raw(b []byte) Item { return Item{b: b} }

// ParseJSON validates that b is exactly one JSON value in valid UTF-8 and
// returns it as an Item. Surrounding whitespace is trimmed; interior
// formatting and number literals are preserved. Values containing raw
// newlines are compacted so the item is always a single NDJSON line.
func ParseJSON(b []byte) (Item, error) {
	t := bytes.TrimSpace(b)
	if len(t) == 0 {
		return Item{}, errs.New(errs.Format, "empty JSON value")
	}
	if !utf8.Valid(t) {
		return Item{}, errs.New(errs.Format, "invalid UTF-8 in JSON value")
	}
	if !json.Valid(t) {
		return Item{}, errs.New(errs.Format, "invalid JSON value: %s", truncate(t, 80))
	}
	if bytes.IndexByte(t, '\n') >= 0 || bytes.IndexByte(t, '\r') >= 0 {
		var buf bytes.Buffer
		if err := json.Compact(&buf, t); err != nil {
			return Item{}, errs.New(errs.Format, "invalid JSON value: %v", err)
		}
		return Item{b: buf.Bytes()}, nil
	}
	return Item{b: t}, nil
}

func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "…"
}

// Marshal encodes a Go value as a JSON Item. json.Number and json.RawMessage
// values are emitted verbatim; HTML escaping is disabled. Map keys are sorted
// (use Object for ordered output).
func Marshal(v any) (Item, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return Item{}, errs.New(errs.Format, "cannot encode value as JSON: %v", err)
	}
	return Item{b: bytes.TrimRight(buf.Bytes(), "\n")}, nil
}

// MustMarshal is Marshal for values known to be encodable; it panics on error.
func MustMarshal(v any) Item {
	it, err := Marshal(v)
	if err != nil {
		panic(err)
	}
	return it
}

// String returns a JSON string Item.
func String(s string) Item { return MustMarshal(s) }

// Bytes returns the item's bytes. The caller must not modify them.
func (it Item) Bytes() []byte { return it.b }

// Len returns the item's size in bytes.
func (it Item) Len() int { return len(it.b) }

func (it Item) String() string { return string(it.b) }

// Value decodes a JSON item into Go values: map[string]any, []any, string,
// bool, nil and json.Number (numbers are never converted to float64).
func (it Item) Value() (any, error) {
	dec := json.NewDecoder(bytes.NewReader(it.b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, errs.New(errs.Format, "invalid JSON item: %v", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errs.New(errs.Format, "trailing data after JSON item")
	}
	return v, nil
}

// Field is one member of a JSON object, with its value kept raw.
type Field struct {
	Name  string
	Value Item
}

// Fields splits a JSON object item into its top-level members in document
// order, keeping every value as raw bytes (lossless). It reports ok=false if
// the item is not an object.
func (it Item) Fields() (fields []Field, ok bool, err error) { return it.AppendFields(nil) }

// AppendFields is Fields with a caller-provided buffer: the members are
// appended to dst[:0], so a loop over many items allocates nothing.
func (it Item) AppendFields(dst []Field) (fields []Field, ok bool, err error) {
	b := it.b
	i := skipWS(b, 0)
	if i >= len(b) || b[i] != '{' {
		return nil, false, nil
	}
	bad := func() ([]Field, bool, error) {
		return nil, false, errs.New(errs.Format, "invalid JSON object: %s", truncate(b, 80))
	}
	i = skipWS(b, i+1)
	if i < len(b) && b[i] == '}' {
		return nil, true, nil
	}
	if dst == nil {
		dst = make([]Field, 0, 8)
	}
	fields = dst[:0]
	for {
		i = skipWS(b, i)
		if i >= len(b) || b[i] != '"' {
			return bad()
		}
		ks := i
		i = skipString(b, i)
		if i < 0 {
			return bad()
		}
		var name string
		raw := b[ks+1 : i-1]
		if bytes.IndexByte(raw, '\\') < 0 {
			// Item bytes are immutable, so the name can alias them instead
			// of being copied (one allocation per member otherwise).
			name = unsafe.String(unsafe.SliceData(raw), len(raw))
		} else {
			var decoded string
			if json.Unmarshal(b[ks:i], &decoded) != nil {
				return bad()
			}
			name = decoded
		}
		i = skipWS(b, i)
		if i >= len(b) || b[i] != ':' {
			return bad()
		}
		i = skipWS(b, i+1)
		vs := i
		i = skipValue(b, i)
		if i < 0 {
			return bad()
		}
		fields = append(fields, Field{Name: name, Value: Item{b: b[vs:i:i]}})
		i = skipWS(b, i)
		if i >= len(b) {
			return bad()
		}
		if b[i] == ',' {
			i++
			continue
		}
		if b[i] == '}' {
			return fields, true, nil
		}
		return bad()
	}
}

func skipWS(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\n' || b[i] == '\r') {
		i++
	}
	return i
}

// skipString returns the index after the string starting at b[i] == '"'.
func skipString(b []byte, i int) int {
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

// skipValue returns the index after the JSON value starting at b[i].
func skipValue(b []byte, i int) int {
	if i >= len(b) {
		return -1
	}
	switch b[i] {
	case '"':
		return skipString(b, i)
	case '{', '[':
		depth := 0
		for i < len(b) {
			switch b[i] {
			case '"':
				i = skipString(b, i)
				if i < 0 {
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

// Object builds a JSON object item from ordered fields.
func Object(fields []Field) Item { return Item{b: AppendObject(nil, fields)} }

// AppendObject appends the JSON object made of the ordered fields to dst.
func AppendObject(dst []byte, fields []Field) []byte {
	dst = append(dst, '{')
	for i, f := range fields {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendQuoted(dst, f.Name)
		dst = append(dst, ':')
		if len(f.Value.b) == 0 {
			dst = append(dst, "null"...)
		} else {
			dst = append(dst, f.Value.b...)
		}
	}
	return append(dst, '}')
}

func appendQuoted(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 || c == '"' || c == '\\' || c >= 0x80 {
			return append(dst, String(s).b...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, s...)
	return append(dst, '"')
}

// Array builds a JSON array item from items.
func Array(items []Item) Item {
	n := 2
	for _, it := range items {
		n += len(it.b) + 1
	}
	buf := make([]byte, 0, n)
	buf = append(buf, '[')
	for i, it := range items {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = append(buf, it.b...)
	}
	buf = append(buf, ']')
	return Item{b: buf}
}

// Elements splits a JSON array item into raw elements; ok=false if the item
// is not an array. The elements share the item's memory.
func (it Item) Elements() (elems []Item, ok bool, err error) {
	t := bytes.TrimSpace(it.b)
	if len(t) == 0 || t[0] != '[' {
		return nil, false, nil
	}
	if !json.Valid(t) {
		return nil, false, errs.New(errs.Format, "invalid JSON array: %s", truncate(t, 80))
	}
	return splitArray(t)
}

// ValidElements is Elements for an item that is known to be valid JSON (one
// that ParseJSON or a codec produced): it does not validate again.
func (it Item) ValidElements() (elems []Item, ok bool, err error) {
	t := bytes.TrimSpace(it.b)
	if len(t) == 0 || t[0] != '[' {
		return nil, false, nil
	}
	return splitArray(t)
}

// splitArray splits the valid JSON array t at its top-level commas.
func splitArray(t []byte) ([]Item, bool, error) {
	bad := func() ([]Item, bool, error) {
		return nil, false, errs.New(errs.Format, "invalid JSON array: %s", truncate(t, 80))
	}
	i := skipSpace(t, 1)
	if i < len(t) && t[i] == ']' {
		return []Item{}, true, nil
	}
	elems := make([]Item, 0, 1+bytes.Count(t, []byte("},")))
	for {
		end := skipValue(t, i)
		if end < 0 {
			return bad()
		}
		elems = append(elems, Item{b: t[i:end:end]})
		i = skipSpace(t, end)
		if i >= len(t) {
			return bad()
		}
		switch t[i] {
		case ',':
			i = skipSpace(t, i+1)
		case ']':
			return elems, true, nil
		default:
			return bad()
		}
	}
}

func skipSpace(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\n' || b[i] == '\r') {
		i++
	}
	return i
}

// Batch is an immutable, ordered group of items: the transport unit between
// nodes. Batches never imply logical (window) boundaries. The same Batch value
// may be delivered to several consumers; nobody may modify it.
type Batch struct {
	items []Item
	size  int
	// spooled > 0: the items are not in memory (see SpooledBatch)
	spooled int
}

// MaxBatchItems is the default maximum number of items per batch.
const MaxBatchItems = 256

// NewBatch creates a batch that takes ownership of items (the caller must not
// modify the slice afterwards).
func NewBatch(items []Item) Batch {
	n := 0
	for _, it := range items {
		n += len(it.b)
	}
	return Batch{items: items, size: n}
}

// BatchOf creates a batch from the given items.
func BatchOf(items ...Item) Batch { return NewBatch(items) }

// SpooledBatch describes n items of size payload bytes that are stored
// somewhere else — a batch file written through SlicerOptions.Spool — and are
// not held in memory. Len and Bytes report them, so counters stay right; All
// yields nothing, Items is empty and At panics. Only a Slicer whose Spool
// keeps the items returns such a batch, and only the adapter that registered
// that Spool reads it.
func SpooledBatch(n, size int) Batch { return Batch{size: size, spooled: n} }

// Spooled reports whether the batch's items are stored outside memory.
func (b Batch) Spooled() bool { return b.spooled > 0 }

// Len returns the number of items.
func (b Batch) Len() int {
	if b.spooled > 0 {
		return b.spooled
	}
	return len(b.items)
}

// Bytes returns the total payload size of the items in bytes.
func (b Batch) Bytes() int { return b.size }

// At returns item i.
func (b Batch) At(i int) Item { return b.items[i] }

// All iterates over the items in order.
func (b Batch) All() iter.Seq2[int, Item] {
	return func(yield func(int, Item) bool) {
		for i, it := range b.items {
			if !yield(i, it) {
				return
			}
		}
	}
}

// Slice returns the sub-batch [i, j) sharing the same immutable items.
func (b Batch) Slice(i, j int) Batch { return NewBatch(b.items[i:j:j]) }

// Items returns a copy of the items.
func (b Batch) Items() []Item { return append([]Item(nil), b.items...) }

func (b Batch) String() string { return fmt.Sprintf("Batch(%d items, %d bytes)", b.Len(), b.size) }
