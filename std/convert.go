package std

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"io"
	"unicode/utf8"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/stream"
)

func init() {
	register("json-parse", &pipe{run: runJSONParse})
	register("json-format", &pipe{run: runJSONFormat})
	register("csv-decode", &pipe{check: checkCSV, run: runCSVDecode})
	register("csv-encode", &pipe{check: checkCSV, run: runCSVEncode})
}

// std:json-parse — text (NDJSON) → records. Lines may span chunk boundaries;
// the carry-over buffer is bounded by stream.MaxLineBytes.
func runJSONParse(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	out := nio.Out("out")
	var carry []byte
	var line int64
	parse := func(raw []byte, items []stream.Item) ([]stream.Item, error) {
		line++
		if line == 1 && bytes.HasPrefix(raw, []byte{0xEF, 0xBB, 0xBF}) {
			return items, errs.New(errs.Format, "line 1: byte order mark is not allowed")
		}
		if len(bytes.TrimSpace(raw)) == 0 {
			return items, errs.New(errs.Format, "line %d: blank lines are not allowed in NDJSON", line)
		}
		it, err := stream.ParseJSON(raw)
		if err != nil {
			return items, errs.New(errs.Format, "line %d: %s", line, errs.As(err, errs.Format).Message)
		}
		return append(items, it), nil
	}
	err := eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		var items []stream.Item
		for _, chunk := range b.All() {
			data := chunk.Bytes()
			for len(data) > 0 {
				i := bytes.IndexByte(data, '\n')
				if i < 0 {
					if len(carry)+len(data) > stream.MaxLineBytes {
						return errs.New(errs.Format, "line %d exceeds %d bytes", line+1, stream.MaxLineBytes)
					}
					carry = append(carry, data...)
					break
				}
				raw := data[:i] // chunks are immutable: items may alias them
				if len(carry) > 0 {
					if len(carry)+i > stream.MaxLineBytes {
						return errs.New(errs.Format, "line %d exceeds %d bytes", line+1, stream.MaxLineBytes)
					}
					raw = append(carry, raw...)
					carry = nil
				}
				var err error
				if items, err = parse(raw, items); err != nil {
					return err
				}
				data = data[i+1:]
				if len(items) >= stream.MaxBatchItems {
					if err := out.Write(ctx, stream.NewBatch(items)); err != nil {
						return err
					}
					items = nil
				}
			}
		}
		if len(items) > 0 {
			return out.Write(ctx, stream.NewBatch(items))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(carry) > 0 { // final line without a newline is tolerated
		items, err := parse(carry, nil)
		if err != nil {
			return err
		}
		return out.Write(ctx, stream.NewBatch(items))
	}
	return nil
}

// std:json-format — records → text: one NDJSON line per item, one text chunk
// per input batch. Items are copied, never decoded.
func runJSONFormat(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	out := nio.Out("out")
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		buf := make([]byte, 0, b.Bytes()+b.Len())
		for _, it := range b.All() {
			raw := it.Bytes()
			if bytes.ContainsAny(raw, " \t\r\n") { // maybe not compact: strip insignificant whitespace
				w := bytes.NewBuffer(buf)
				if err := json.Compact(w, raw); err != nil {
					return errs.New(errs.Runtime, "std:json-format: item is not valid JSON: %s", clip(it))
				}
				buf = w.Bytes()
			} else {
				buf = append(buf, raw...)
			}
			buf = append(buf, '\n')
		}
		return out.Write(ctx, stream.BatchOf(stream.Raw(buf)))
	})
}

func checkCSV(ctx context.Context, n *adapter.Node) error {
	_, err := csvOptions(n)
	return err
}

func csvOptions(n *adapter.Node) (stream.CSVOptions, error) {
	o := stream.CSVOptions{Header: n.Params.Bool("header", true)}
	if d := n.Params.String("delimiter"); d != "" {
		r, size := utf8.DecodeRuneInString(d)
		if size != len(d) || r == utf8.RuneError || r == '"' || r == '\n' || r == '\r' {
			return o, errs.New(errs.Param, "parameter \"delimiter\" must be exactly one character (not a quote or line break)")
		}
		o.Delimiter = r
	}
	if n.Params.Has("fields") {
		fields, ok := n.Params.Strings("fields")
		if !ok || len(fields) == 0 {
			return o, errs.New(errs.Param, "parameter \"fields\" must be a non-empty list of field names")
		}
		o.Fields = fields
	}
	return o, nil
}

// batchReader exposes a stream of text/binary chunks as an io.Reader.
type batchReader struct {
	ctx  context.Context
	r    stream.Reader
	cur  stream.Batch
	i    int
	rest []byte
	err  error
}

func (br *batchReader) Read(p []byte) (int, error) {
	for len(br.rest) == 0 {
		if br.err != nil {
			return 0, br.err
		}
		if br.i < br.cur.Len() {
			br.rest = br.cur.At(br.i).Bytes()
			br.i++
			continue
		}
		b, err := br.r.Read(br.ctx)
		if err != nil {
			br.err = err
			return 0, err
		}
		br.cur, br.i = b, 0
	}
	n := copy(p, br.rest)
	br.rest = br.rest[n:]
	return n, nil
}

var _ io.Reader = (*batchReader)(nil)

// bomSkipper drops one leading UTF-8 byte order mark.
type bomSkipper struct {
	r    io.Reader
	done bool
}

func (b *bomSkipper) Read(p []byte) (int, error) {
	if b.done {
		return b.r.Read(p)
	}
	b.done = true
	var head [3]byte
	n, err := io.ReadFull(b.r, head[:])
	if n == 3 && string(head[:]) == "\uFEFF" {
		return b.r.Read(p)
	}
	if err == io.ErrUnexpectedEOF || err == io.EOF {
		err = nil
	}
	return copy(p, head[:n]), err // len(p) >= 3: encoding/csv reads through bufio
}

// std:csv-decode — text (CSV) → records of string values, streaming. State:
// one row.
func runCSVDecode(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	o, err := csvOptions(n)
	if err != nil {
		return err
	}
	src := &batchReader{ctx: ctx, r: nio.In("in")}
	cr := csv.NewReader(bufio.NewReaderSize(&bomSkipper{r: src}, 64<<10))
	if o.Delimiter != 0 {
		cr.Comma = o.Delimiter
	}
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = true
	names := o.Fields
	if o.Header {
		names = nil
	}
	needHeader := o.Header
	out := nio.Out("out")
	var buf []byte
	var ends []int
	flush := func() error {
		if len(ends) == 0 {
			return nil
		}
		b := sliceBatch(buf, ends)
		buf, ends = nil, nil
		return out.Write(ctx, b)
	}
	row := 0
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			return flush()
		}
		if err != nil {
			if src.err != nil && src.err != io.EOF {
				return src.err // the upstream failure, not a CSV syntax error
			}
			return errs.New(errs.Format, "invalid CSV: %v", err)
		}
		row++
		if needHeader {
			needHeader = false
			names = append([]string(nil), rec...)
			seen := make(map[string]bool, len(names))
			for i, h := range names {
				if h == "" {
					return errs.New(errs.Format, "CSV header: column %d has an empty name", i+1)
				}
				if seen[h] {
					return errs.New(errs.Format, "CSV header has the duplicate column %q", h)
				}
				seen[h] = true
			}
			continue
		}
		if names != nil {
			if len(rec) != len(names) {
				return errs.New(errs.Format, "CSV row %d has %d fields, expected %d", row, len(rec), len(names))
			}
			buf = append(buf, '{')
			for i, v := range rec {
				if i > 0 {
					buf = append(buf, ',')
				}
				buf = appendJSONString(buf, names[i])
				buf = append(buf, ':')
				buf = appendJSONString(buf, v)
			}
			buf = append(buf, '}')
		} else {
			buf = append(buf, '[')
			for i, v := range rec {
				if i > 0 {
					buf = append(buf, ',')
				}
				buf = appendJSONString(buf, v)
			}
			buf = append(buf, ']')
		}
		ends = append(ends, len(buf))
		if len(ends) >= 512 || len(buf) >= 1<<20 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
}

func appendJSONString(dst []byte, s string) []byte {
	return append(dst, stream.String(s).Bytes()...)
}

// appendCSVField writes one field with minimal RFC 4180 quoting.
func appendCSVField(dst []byte, f []byte, delim string) []byte {
	if !bytes.ContainsAny(f, "\"\r\n") && !bytes.Contains(f, []byte(delim)) {
		return append(dst, f...)
	}
	dst = append(dst, '"')
	for _, c := range f {
		if c == '"' {
			dst = append(dst, '"')
		}
		dst = append(dst, c)
	}
	return append(dst, '"')
}

// std:csv-encode — records → text (CSV). Columns are `fields`, or the member
// names of the first record (then any later unknown member fails). Rows end
// with LF. State: the column list.
func runCSVEncode(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	o, err := csvOptions(n)
	if err != nil {
		return err
	}
	delim := ","
	if o.Delimiter != 0 {
		delim = string(o.Delimiter)
	}
	cols, strict := o.Fields, false
	index := map[string]int{}
	setCols := func(c []string) {
		cols = c
		for i, name := range c {
			index[name] = i
		}
	}
	if cols != nil {
		setCols(cols)
	}
	headerDone := !o.Header
	header := func(dst []byte) []byte {
		headerDone = true
		for i, c := range cols {
			if i > 0 {
				dst = append(dst, delim...)
			}
			dst = appendCSVField(dst, []byte(c), delim)
		}
		return append(dst, '\n')
	}
	out := nio.Out("out")
	var ordinal int64
	err = eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		buf := make([]byte, 0, b.Bytes())
		var cells [][]byte
		for _, it := range b.All() {
			ordinal++
			fs, isObj, err := it.Fields()
			if err != nil {
				return err
			}
			if !isObj {
				return errs.New(errs.Runtime, "item %d: std:csv-encode needs JSON objects, got %s", ordinal, clip(it))
			}
			if cols == nil {
				c := make([]string, len(fs))
				for i := range fs {
					c[i] = fs[i].Name
				}
				setCols(c)
				strict = true
			}
			if !headerDone {
				buf = header(buf)
			}
			if cap(cells) < len(cols) {
				cells = make([][]byte, len(cols))
			}
			cells = cells[:len(cols)]
			clear(cells)
			for i := range fs {
				ci, ok := index[fs[i].Name]
				if !ok {
					if strict {
						return errs.New(errs.Runtime, "item %d: member %q is not a CSV column (columns come from the first record)", ordinal, fs[i].Name).
							WithHint("list the columns explicitly with `fields`; other members are then ignored")
					}
					continue
				}
				v := bytes.TrimSpace(fs[i].Value.Bytes())
				switch {
				case len(v) == 0 || v[0] == 'n':
					v = nil
				case v[0] == '{' || v[0] == '[':
					return errs.New(errs.Runtime, "item %d: member %q holds an array or object, which CSV cannot represent losslessly", ordinal, fs[i].Name).
						WithHint("convert it first, for example with std:map")
				case v[0] == '"':
					var str string
					if err := json.Unmarshal(v, &str); err != nil {
						return errs.New(errs.Runtime, "item %d: member %q is not a valid JSON string", ordinal, fs[i].Name)
					}
					v = []byte(str)
				}
				cells[ci] = v
			}
			for i, c := range cells {
				if i > 0 {
					buf = append(buf, delim...)
				}
				buf = appendCSVField(buf, c, delim)
			}
			buf = append(buf, '\n')
		}
		if len(buf) == 0 {
			return nil
		}
		return out.Write(ctx, stream.BatchOf(stream.Raw(buf)))
	})
	if err == nil && !headerDone && cols != nil {
		return out.Write(ctx, stream.BatchOf(stream.Raw(header(nil)))) // empty input, explicit fields
	}
	return err
}
