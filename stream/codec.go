package stream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/openflange/openflange-go/errs"
)

func resourceErr(format string, args ...any) error { return errs.New(errs.Resource, format, args...) }

// MaxLineBytes bounds one NDJSON line (and therefore one JSON item) on read.
const MaxLineBytes = 64 << 20

// ChunkBytes is the read size for text and binary streams.
const ChunkBytes = 64 << 10

// NewDecoder returns a Reader decoding r according to mediaType: NDJSON family
// types yield one JSON item per line, text/plain yields UTF-8-safe chunks,
// everything else yields opaque binary chunks. The Reader does not close r.
// Cancellation is honoured between reads; a Read blocked inside r.Read only
// returns when r does (close r to interrupt it).
func NewDecoder(mediaType string, r io.Reader) Reader {
	c := CanonicalMediaType(mediaType)
	switch {
	case JSONLinesMedia(c):
		return NewNDJSONReader(r)
	case strings.HasPrefix(c, "text/plain"):
		return &chunkReader{r: r, text: true}
	}
	return &chunkReader{r: r}
}

// NewEncoder returns a Writer encoding batches onto w according to mediaType
// (NDJSON family: one line per item; anything else: raw concatenation). Each
// batch is written with a single w.Write call.
func NewEncoder(mediaType string, w io.Writer) Writer {
	if JSONLinesMedia(mediaType) {
		return NewNDJSONWriter(w)
	}
	return WriterFunc(func(ctx context.Context, b Batch) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		buf := make([]byte, 0, b.Bytes())
		for _, it := range b.items {
			buf = append(buf, it.b...)
		}
		_, err := w.Write(buf)
		return err
	})
}

// NDJSONReader decodes NDJSON under the baseline rules: UTF-8, one JSON value
// per "\n"-terminated line, a missing final newline is tolerated, blank lines
// and a byte order mark are E_FORMAT errors.
type NDJSONReader struct {
	br    *bufio.Reader
	line  int64
	eof   bool
	arena []byte
}

// NewNDJSONReader creates an NDJSONReader.
func NewNDJSONReader(r io.Reader) *NDJSONReader {
	return &NDJSONReader{br: bufio.NewReaderSize(r, ChunkBytes)}
}

// Read implements Reader. It returns as soon as at least one item is
// available and no further complete data is buffered, so slow producers are
// forwarded promptly.
func (r *NDJSONReader) Read(ctx context.Context) (Batch, error) {
	if r.eof {
		return Batch{}, io.EOF
	}
	var items []Item
	for {
		if err := ctx.Err(); err != nil {
			return Batch{}, err
		}
		if items == nil {
			items = make([]Item, 0, 64)
		}
		line, err := r.readLine()
		if err != nil && err != io.EOF {
			return Batch{}, err
		}
		atEOF := err == io.EOF
		if !(atEOF && len(line) == 0) {
			r.line++
			if r.line == 1 && bytes.HasPrefix(line, []byte{0xEF, 0xBB, 0xBF}) {
				return Batch{}, errs.New(errs.Format, "NDJSON line 1: byte order mark is not allowed")
			}
			if len(bytes.TrimSpace(line)) == 0 {
				return Batch{}, errs.New(errs.Format, "NDJSON line %d: blank lines are not allowed", r.line)
			}
			it, perr := ParseJSON(line)
			if perr != nil {
				e := errs.As(perr, errs.Format)
				return Batch{}, errs.New(errs.Format, "NDJSON line %d: %s", r.line, e.Message)
			}
			items = append(items, it)
		}
		if atEOF {
			r.eof = true
			if len(items) == 0 {
				return Batch{}, io.EOF
			}
			return NewBatch(items), nil
		}
		if len(items) >= MaxBatchItems || (len(items) > 0 && r.br.Buffered() == 0) {
			return NewBatch(items), nil
		}
	}
}

// readLine returns the next line without its terminator. The returned slice
// is freshly allocated.
// readLine returns the next line without its terminator. Lines are copied
// into a shared arena (one allocation per arenaBytes of input instead of one
// per line); each returned slice has its capacity clipped to its length.
func (r *NDJSONReader) readLine() ([]byte, error) {
	frag, err := r.br.ReadSlice('\n')
	if err == nil || (err == io.EOF && len(frag) <= arenaBytes) {
		if len(frag) > MaxLineBytes {
			return nil, errs.New(errs.Format, "NDJSON line %d exceeds %d bytes", r.line+1, MaxLineBytes)
		}
		n := len(frag)
		if err == nil {
			n-- // drop the newline
		}
		if cap(r.arena)-len(r.arena) < n {
			r.arena = make([]byte, 0, max(arenaBytes, n))
		}
		start := len(r.arena)
		r.arena = append(r.arena, frag[:n]...)
		return r.arena[start:len(r.arena):len(r.arena)], err
	}
	// a line longer than the read buffer: assemble it on its own
	var out []byte
	for {
		if len(out)+len(frag) > MaxLineBytes {
			return nil, errs.New(errs.Format, "NDJSON line %d exceeds %d bytes", r.line+1, MaxLineBytes)
		}
		out = append(out, frag...)
		if err == bufio.ErrBufferFull {
			frag, err = r.br.ReadSlice('\n')
			continue
		}
		if err != nil {
			if err == io.EOF {
				return out, io.EOF
			}
			return nil, errs.Wrap(errs.Runtime, err, "read failed")
		}
		return out[:len(out)-1], nil
	}
}

// arenaBytes is the size of the chunks NDJSON lines are copied into. An item
// that is retained keeps at most its chunk alive.
const arenaBytes = 16 << 10

// NDJSONWriter encodes items as NDJSON lines; every line (including the last)
// ends with "\n".
type NDJSONWriter struct{ w io.Writer }

// NewNDJSONWriter creates an NDJSONWriter.
func NewNDJSONWriter(w io.Writer) *NDJSONWriter { return &NDJSONWriter{w: w} }

// Write implements Writer with one underlying write per batch.
func (w *NDJSONWriter) Write(ctx context.Context, b Batch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.Len() == 0 {
		return nil
	}
	buf := make([]byte, 0, b.Bytes()+b.Len())
	for _, it := range b.items {
		buf = append(buf, it.b...)
		buf = append(buf, '\n')
	}
	_, err := w.w.Write(buf)
	return err
}

type chunkReader struct {
	r    io.Reader
	text bool
	rest []byte
	eof  bool
}

func (c *chunkReader) Read(ctx context.Context) (Batch, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Batch{}, err
		}
		if c.eof {
			return Batch{}, io.EOF
		}
		buf := make([]byte, len(c.rest)+ChunkBytes)
		copy(buf, c.rest)
		n, err := c.r.Read(buf[len(c.rest):])
		buf = buf[:len(c.rest)+n]
		c.rest = nil
		if err != nil {
			if err != io.EOF {
				return Batch{}, errs.Wrap(errs.Runtime, err, "read failed")
			}
			c.eof = true
			if c.text && !utf8.Valid(buf) {
				return Batch{}, errs.New(errs.Format, "text stream is not valid UTF-8")
			}
		} else if c.text {
			// hold back an incomplete trailing rune
			cut := len(buf)
			for i := 1; i <= utf8.UTFMax && i <= len(buf); i++ {
				if utf8.RuneStart(buf[len(buf)-i]) {
					if !utf8.FullRune(buf[len(buf)-i:]) {
						cut = len(buf) - i
					}
					break
				}
			}
			c.rest = append([]byte(nil), buf[cut:]...)
			buf = buf[:cut]
			if !utf8.Valid(buf) {
				return Batch{}, errs.New(errs.Format, "text stream is not valid UTF-8")
			}
		}
		if len(buf) > 0 {
			return BatchOf(Raw(buf)), nil
		}
	}
}

// ---- CSV -------------------------------------------------------------------

// CSVOptions configures CSV conversion.
type CSVOptions struct {
	Header    bool     // decode: first row holds field names; encode: write a header row
	Delimiter rune     // default ','
	Fields    []string // encode: column order (default: keys of the first record)
}

// CSVDecoder converts CSV text into records. With Header, each row becomes an
// object of string values keyed by the header; otherwise an array of strings.
// Values are never type-guessed (use std:cast).
type CSVDecoder struct {
	cr     *csv.Reader
	opts   CSVOptions
	header []string
	row    int
	done   bool
}

// NewCSVDecoder creates a CSVDecoder reading from r.
func NewCSVDecoder(r io.Reader, o CSVOptions) *CSVDecoder {
	cr := csv.NewReader(r)
	if o.Delimiter != 0 {
		cr.Comma = o.Delimiter
	}
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = true
	return &CSVDecoder{cr: cr, opts: o}
}

// Read implements Reader.
func (d *CSVDecoder) Read(ctx context.Context) (Batch, error) {
	if d.done {
		return Batch{}, io.EOF
	}
	var items []Item
	for len(items) < MaxBatchItems {
		if err := ctx.Err(); err != nil {
			return Batch{}, err
		}
		rec, err := d.cr.Read()
		if err == io.EOF {
			d.done = true
			break
		}
		if err != nil {
			var e *errs.Error
			if errors.As(err, &e) {
				return Batch{}, e
			}
			return Batch{}, errs.New(errs.Format, "invalid CSV: %v", err)
		}
		d.row++
		if d.opts.Header && d.header == nil {
			d.header = append([]string(nil), rec...)
			if len(d.header) > 0 {
				d.header[0] = strings.TrimPrefix(d.header[0], "\uFEFF")
			}
			seen := map[string]bool{}
			for _, h := range d.header {
				if seen[h] {
					return Batch{}, errs.New(errs.Format, "CSV header has duplicate column %q", h)
				}
				seen[h] = true
			}
			continue
		}
		if d.opts.Header {
			if len(rec) != len(d.header) {
				return Batch{}, errs.New(errs.Format, "CSV row %d has %d fields; header has %d", d.row, len(rec), len(d.header))
			}
			fs := make([]Field, len(rec))
			for i, v := range rec {
				fs[i] = Field{Name: d.header[i], Value: String(v)}
			}
			items = append(items, Object(fs))
		} else {
			arr := make([]Item, len(rec))
			for i, v := range rec {
				arr[i] = String(v)
			}
			items = append(items, Array(arr))
		}
	}
	if len(items) == 0 {
		return Batch{}, io.EOF
	}
	return NewBatch(items), nil
}

// CSVEncoder converts records (JSON objects, or arrays when no fields are
// known) into CSV text. Strings are written as-is, numbers by their literal,
// booleans as true/false, null as empty, nested values as compact JSON.
type CSVEncoder struct {
	opts    CSVOptions
	fields  []string
	started bool
}

// NewCSVEncoder creates a CSVEncoder.
func NewCSVEncoder(o CSVOptions) *CSVEncoder {
	return &CSVEncoder{opts: o, fields: o.Fields}
}

// Encode converts a batch of records to one CSV text chunk.
func (e *CSVEncoder) Encode(b Batch) (Item, error) {
	var buf bytes.Buffer
	cw := csv.NewWriter(&buf)
	if e.opts.Delimiter != 0 {
		cw.Comma = e.opts.Delimiter
	}
	for _, it := range b.items {
		fields, isObj, err := it.Fields()
		if err != nil {
			return Item{}, err
		}
		var row []string
		if isObj {
			if e.fields == nil {
				for _, f := range fields {
					e.fields = append(e.fields, f.Name)
				}
			}
			if !e.started && e.opts.Header {
				if err := cw.Write(e.fields); err != nil {
					return Item{}, err
				}
			}
			byName := make(map[string]Item, len(fields))
			for _, f := range fields {
				byName[f.Name] = f.Value
			}
			row = make([]string, len(e.fields))
			for i, name := range e.fields {
				row[i] = csvCell(byName[name])
			}
		} else {
			elems, isArr, err := it.Elements()
			if err != nil {
				return Item{}, err
			}
			if !isArr {
				return Item{}, errs.New(errs.Format, "cannot encode a non-object, non-array item as a CSV row: %s", truncate(it.b, 60))
			}
			if !e.started && e.opts.Header && e.fields != nil {
				if err := cw.Write(e.fields); err != nil {
					return Item{}, err
				}
			}
			row = make([]string, len(elems))
			for i, el := range elems {
				row[i] = csvCell(el)
			}
		}
		e.started = true
		if err := cw.Write(row); err != nil {
			return Item{}, err
		}
	}
	cw.Flush()
	return Raw(buf.Bytes()), cw.Error()
}

func csvCell(v Item) string {
	t := bytes.TrimSpace(v.b)
	if len(t) == 0 || bytes.Equal(t, []byte("null")) {
		return ""
	}
	if t[0] == '"' {
		var s string
		if json.Unmarshal(t, &s) == nil {
			return s
		}
	}
	return string(t)
}

// ---- window frames ---------------------------------------------------------

// WindowMeta is the header of a window frame (proposed framing, baseline §3).
type WindowMeta struct {
	Index     int64           `json:"index"`
	Partition json.RawMessage `json:"partition"`
	Start     int64           `json:"start"`
	End       int64           `json:"end"`
	Final     bool            `json:"final"`
	Partial   bool            `json:"partial"`
}

// Window is one complete logical window.
type Window struct {
	Meta  WindowMeta
	Items []Item
}

// Frame encodes the window as one item for a `windows` port:
// {"window":{...},"items":[...]}.
func (w Window) Frame() Item {
	meta := w.Meta
	if len(meta.Partition) == 0 {
		meta.Partition = json.RawMessage("null")
	}
	return Object([]Field{{Name: "window", Value: MustMarshal(meta)}, {Name: "items", Value: Array(w.Items)}})
}

// ParseWindow decodes a window frame item.
func ParseWindow(it Item) (Window, error) {
	var raw struct {
		Window *WindowMeta       `json:"window"`
		Items  []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(it.b, &raw); err != nil || raw.Window == nil || raw.Items == nil {
		return Window{}, errs.New(errs.Format, "item is not a window frame: %s", truncate(it.b, 80))
	}
	w := Window{Meta: *raw.Window, Items: make([]Item, len(raw.Items))}
	for i, r := range raw.Items {
		w.Items[i] = Item{b: r}
	}
	return w, nil
}
