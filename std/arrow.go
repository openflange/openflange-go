//go:build !openflange_noarrow

package std

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/stream"
)

// ArrowAvailable reports whether std:ndjson-to-arrow / std:arrow-to-ndjson
// are implemented in this build.
const ArrowAvailable = true

// MaxArrowBatchSize bounds the rows held by std:ndjson-to-arrow.
const MaxArrowBatchSize = 1_000_000

func init() {
	register("ndjson-to-arrow", &pipe{check: checkToArrow, run: runToArrow})
	register("arrow-to-ndjson", &pipe{run: runFromArrow})
}

var (
	decimalTypeRe   = regexp.MustCompile(`^decimal128\(\s*([0-9]{1,2})\s*,\s*([0-9]{1,2})\s*\)$`)
	timestampTypeRe = regexp.MustCompile(`^timestamp\[\s*(s|ms|us|ns)\s*,\s*UTC\s*\]$`)
	arrowPrimitives = map[string]arrow.DataType{
		"int8": arrow.PrimitiveTypes.Int8, "int16": arrow.PrimitiveTypes.Int16, "int32": arrow.PrimitiveTypes.Int32, "int64": arrow.PrimitiveTypes.Int64,
		"uint8": arrow.PrimitiveTypes.Uint8, "uint16": arrow.PrimitiveTypes.Uint16, "uint32": arrow.PrimitiveTypes.Uint32, "uint64": arrow.PrimitiveTypes.Uint64,
		"float64": arrow.PrimitiveTypes.Float64, "utf8": arrow.BinaryTypes.String, "binary": arrow.BinaryTypes.Binary,
		"bool": arrow.FixedWidthTypes.Boolean, "date32": arrow.FixedWidthTypes.Date32,
	}
	timeUnits = map[string]arrow.TimeUnit{"s": arrow.Second, "ms": arrow.Millisecond, "us": arrow.Microsecond, "ns": arrow.Nanosecond}
)

const arrowTypeList = "int8…int64, uint8…uint64, float64, utf8, bool, binary, decimal128(p,s), timestamp[s|ms|us|ns, UTC], date32"

// ParseArrowType parses a type name of the OpenFlange Arrow schema form.
func ParseArrowType(name string) (arrow.DataType, error) {
	name = strings.TrimSpace(name)
	if dt, ok := arrowPrimitives[name]; ok {
		return dt, nil
	}
	if m := decimalTypeRe.FindStringSubmatch(name); m != nil {
		p, _ := strconv.Atoi(m[1])
		s, _ := strconv.Atoi(m[2])
		if p < 1 || p > 38 || s > p {
			return nil, errs.New(errs.Param, "Arrow type %q: precision must be 1..38 and scale 0..precision", name)
		}
		return &arrow.Decimal128Type{Precision: int32(p), Scale: int32(s)}, nil
	}
	if m := timestampTypeRe.FindStringSubmatch(name); m != nil {
		return &arrow.TimestampType{Unit: timeUnits[m[1]], TimeZone: "UTC"}, nil
	}
	return nil, errs.New(errs.Param, "Arrow type %q is not supported by std:ndjson-to-arrow", name).WithHint("supported types: %s", arrowTypeList)
}

// ParseArrowSchema converts the JSON form {fields: [{name, type, nullable}]}
// (nullable defaults to true) into an Arrow schema.
func ParseArrowSchema(v any) (*arrow.Schema, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, errs.New(errs.Param, "parameter \"schema\" must be an Arrow schema object {fields: [{name, type, nullable}]}")
	}
	list, ok := obj["fields"].([]any)
	if !ok || len(list) == 0 {
		return nil, errs.New(errs.Param, "parameter \"schema\": `fields` must be a non-empty list of {name, type, nullable}")
	}
	for k := range obj {
		if k != "fields" {
			return nil, errs.New(errs.Param, "parameter \"schema\": unknown key %q (expected only `fields`)", k)
		}
	}
	fields := make([]arrow.Field, 0, len(list))
	seen := map[string]bool{}
	for i, e := range list {
		f, ok := e.(map[string]any)
		if !ok {
			return nil, errs.New(errs.Param, "parameter \"schema\": fields[%d] must be an object {name, type, nullable}", i)
		}
		name, _ := f["name"].(string)
		typ, _ := f["type"].(string)
		if name == "" || typ == "" {
			return nil, errs.New(errs.Param, "parameter \"schema\": fields[%d] needs a non-empty `name` and `type`", i)
		}
		if seen[name] {
			return nil, errs.New(errs.Param, "parameter \"schema\": duplicate field %q", name)
		}
		seen[name] = true
		nullable := true
		for k, val := range f {
			switch k {
			case "name", "type":
			case "nullable":
				if nullable, ok = val.(bool); !ok {
					return nil, errs.New(errs.Param, "parameter \"schema\": fields[%d].nullable must be a boolean", i)
				}
			default:
				return nil, errs.New(errs.Param, "parameter \"schema\": fields[%d] has the unknown key %q", i, k)
			}
		}
		dt, err := ParseArrowType(typ)
		if err != nil {
			return nil, err
		}
		fields = append(fields, arrow.Field{Name: name, Type: dt, Nullable: nullable})
	}
	return arrow.NewSchema(fields, nil), nil
}

func checkToArrow(ctx context.Context, n *adapter.Node) error {
	if bs := n.Params.Int("batchSize", 1024); bs < 1 || bs > MaxArrowBatchSize {
		return errs.New(errs.Param, "parameter \"batchSize\" must be between 1 and %d", MaxArrowBatchSize)
	}
	sch, err := ParseArrowSchema(n.Params["schema"])
	if err != nil {
		return err
	}
	n.Prepared = sch
	return nil
}

// errLossy reports why a JSON value cannot be stored exactly.
type errLossy string

func (e errLossy) Error() string { return string(e) }

func jsonKind(v []byte) byte {
	switch c := v[0]; {
	case c == '"':
		return 's'
	case c == 't' || c == 'f':
		return 'b'
	case c == 'n':
		return 0
	case c == '{' || c == '[':
		return 'o'
	}
	return 'n'
}

func jsonString(v []byte) (string, error) {
	if jsonKind(v) != 's' {
		return "", errLossy("expected a string")
	}
	var s string
	if err := json.Unmarshal(v, &s); err != nil {
		return "", errLossy("invalid JSON string")
	}
	return s, nil
}

// appendArrow appends one non-null JSON value to a column, exactly or not at all.
func appendArrow(b array.Builder, dt arrow.DataType, v []byte) error {
	lit := string(v)
	needInt := func() error {
		if jsonKind(v) != 'n' || !intLitRe.MatchString(lit) {
			return errLossy("expected an integer literal")
		}
		return nil
	}
	switch bld := b.(type) {
	case *array.Int8Builder, *array.Int16Builder, *array.Int32Builder, *array.Int64Builder:
		if err := needInt(); err != nil {
			return err
		}
		bits := dt.(arrow.FixedWidthDataType).BitWidth()
		i, err := strconv.ParseInt(lit, 10, bits)
		if err != nil {
			return errLossy("integer is outside the range of " + dt.Name())
		}
		switch bb := bld.(type) {
		case *array.Int8Builder:
			bb.Append(int8(i))
		case *array.Int16Builder:
			bb.Append(int16(i))
		case *array.Int32Builder:
			bb.Append(int32(i))
		case *array.Int64Builder:
			bb.Append(i)
		}
	case *array.Uint8Builder, *array.Uint16Builder, *array.Uint32Builder, *array.Uint64Builder:
		if err := needInt(); err != nil {
			return err
		}
		bits := dt.(arrow.FixedWidthDataType).BitWidth()
		u, err := strconv.ParseUint(lit, 10, bits)
		if err != nil {
			return errLossy("integer is outside the range of " + dt.Name())
		}
		switch bb := bld.(type) {
		case *array.Uint8Builder:
			bb.Append(uint8(u))
		case *array.Uint16Builder:
			bb.Append(uint16(u))
		case *array.Uint32Builder:
			bb.Append(uint32(u))
		case *array.Uint64Builder:
			bb.Append(u)
		}
	case *array.Float64Builder:
		if jsonKind(v) != 'n' {
			return errLossy("expected a number")
		}
		f, err := strconv.ParseFloat(lit, 64)
		if err != nil || math.IsInf(f, 0) {
			return errLossy("number is outside the range of float64")
		}
		// exact means: the shortest literal of the stored double is the same number
		back := strconv.FormatFloat(f, 'e', -1, 64)
		if !bytes.Equal(appendCanonNumber(nil, back), appendCanonNumber(nil, lit)) {
			return errLossy("number cannot be stored in a float64 without rounding (use a decimal128 column)")
		}
		bld.Append(f)
	case *array.StringBuilder:
		s, err := jsonString(v)
		if err != nil {
			return err
		}
		bld.Append(s)
	case *array.BooleanBuilder:
		if jsonKind(v) != 'b' {
			return errLossy("expected true or false")
		}
		bld.Append(v[0] == 't')
	case *array.BinaryBuilder:
		s, err := jsonString(v)
		if err != nil {
			return errLossy("expected a base64 string")
		}
		raw, err := base64.StdEncoding.Strict().DecodeString(s)
		if err != nil {
			return errLossy("string is not valid standard base64")
		}
		bld.Append(raw)
	case *array.Decimal128Builder:
		if jsonKind(v) != 'n' {
			return errLossy("expected a number")
		}
		d := dt.(*arrow.Decimal128Type)
		canon := string(appendCanonNumber(nil, lit))
		unscaled := new(big.Int)
		if canon != "0" {
			mant, expStr, _ := strings.Cut(canon, "e")
			exp, err := strconv.Atoi(expStr)
			if err != nil {
				return errLossy("number does not fit " + dt.String())
			}
			shift := exp + int(d.Scale)
			digits := len(strings.TrimPrefix(mant, "-")) + shift
			if shift < 0 {
				return errLossy(fmt.Sprintf("number has more than %d fraction digits", d.Scale))
			}
			if digits > int(d.Precision) {
				return errLossy(fmt.Sprintf("number has more than %d significant digits at scale %d", d.Precision, d.Scale))
			}
			unscaled.SetString(mant+strings.Repeat("0", shift), 10)
		}
		bld.Append(decimal128.FromBigInt(unscaled))
	case *array.TimestampBuilder:
		s, err := jsonString(v)
		if err != nil {
			return errLossy("expected an RFC 3339 string")
		}
		ts := dt.(*arrow.TimestampType)
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil || !strings.HasSuffix(s, "Z") {
			return errLossy("expected an RFC 3339 timestamp in UTC (suffix Z)")
		}
		var val int64
		sec, ns := t.Unix(), int64(t.Nanosecond())
		var per, div int64
		switch ts.Unit {
		case arrow.Second:
			per, div = 1, 1e9
		case arrow.Millisecond:
			per, div = 1e3, 1e6
		case arrow.Microsecond:
			per, div = 1e6, 1e3
		default:
			per, div = 1e9, 1
		}
		if ns%div != 0 {
			return errLossy("timestamp is more precise than the column unit " + ts.Unit.String())
		}
		if sec > -9_000_000_000 && sec < 9_000_000_000 { // cannot overflow for any unit
			val = sec*per + ns/div
		} else {
			wide := new(big.Int).Mul(big.NewInt(sec), big.NewInt(per))
			wide.Add(wide, big.NewInt(ns/div))
			if !wide.IsInt64() {
				return errLossy("timestamp is outside the range of the column")
			}
			val = wide.Int64()
		}
		bld.Append(arrow.Timestamp(val))
	case *array.Date32Builder:
		s, err := jsonString(v)
		if err != nil {
			return errLossy("expected a YYYY-MM-DD string")
		}
		t, err := time.Parse("2006-01-02", s)
		if err != nil {
			return errLossy("expected a YYYY-MM-DD date")
		}
		bld.Append(arrow.Date32(t.Unix() / 86400))
	default:
		return errLossy("unsupported column type " + dt.String())
	}
	return nil
}

// std:ndjson-to-arrow — records → Arrow IPC stream. Values are stored exactly
// or the run fails with E_FORMAT. State: at most `batchSize` rows.
func runToArrow(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	sch, err := prepared[*arrow.Schema](ctx, n, checkToArrow)
	if err != nil {
		return err
	}
	batchSize := int(n.Params.Int("batchSize", 1024))
	out := nio.Out("out")
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(sch))
	rb := array.NewRecordBuilder(memory.DefaultAllocator, sch)
	defer rb.Release()
	index := make(map[string]int, sch.NumFields())
	for i, f := range sch.Fields() {
		index[f.Name] = i
	}
	set := make([]bool, sch.NumFields())
	rows := 0
	emit := func() error { // one stream chunk per Arrow message group
		if buf.Len() == 0 {
			return nil
		}
		chunk := append([]byte(nil), buf.Bytes()...)
		buf.Reset()
		return out.Write(ctx, stream.BatchOf(stream.Raw(chunk)))
	}
	flush := func() error {
		if rows == 0 {
			return nil
		}
		rec := rb.NewRecordBatch()
		rows = 0
		err := w.Write(rec)
		rec.Release()
		if err != nil {
			return errs.New(errs.Runtime, "std:ndjson-to-arrow: writing a record batch failed: %v", err)
		}
		return emit()
	}
	var ordinal int64
	err = eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		for _, it := range b.All() {
			ordinal++
			fs, isObj, err := it.Fields()
			if err != nil {
				return err
			}
			if !isObj {
				return errs.New(errs.Format, "item %d: std:ndjson-to-arrow needs JSON objects, got %s", ordinal, clip(it))
			}
			clear(set)
			for i := range fs {
				ci, ok := index[fs[i].Name]
				if !ok {
					return errs.New(errs.Format, "item %d: member %q is not described by the schema and would be lost", ordinal, fs[i].Name).
						WithHint("project the records first (std:select) or add the field to `schema`")
				}
				if set[ci] {
					return errs.New(errs.Format, "item %d: member %q occurs twice", ordinal, fs[i].Name)
				}
				set[ci] = true
				v := bytes.TrimSpace(fs[i].Value.Bytes())
				f := sch.Field(ci)
				if len(v) == 0 || jsonKind(v) == 0 {
					if !f.Nullable {
						return errs.New(errs.Format, "item %d: member %q is null but the column is not nullable", ordinal, f.Name)
					}
					rb.Field(ci).AppendNull()
					continue
				}
				if err := appendArrow(rb.Field(ci), f.Type, v); err != nil {
					return errs.New(errs.Format, "item %d: member %q = %s cannot be stored as %s: %s", ordinal, f.Name, clip(fs[i].Value), f.Type, err)
				}
			}
			for ci, ok := range set {
				if ok {
					continue
				}
				f := sch.Field(ci)
				if !f.Nullable {
					return errs.New(errs.Format, "item %d: member %q is missing but the column is not nullable", ordinal, f.Name)
				}
				rb.Field(ci).AppendNull()
			}
			if rows++; rows >= batchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	if err := w.Close(); err != nil { // writes the schema for an empty input, and the end-of-stream marker
		return errs.New(errs.Runtime, "std:ndjson-to-arrow: closing the stream failed: %v", err)
	}
	return emit()
}

// arrowWriter renders one column cell as JSON.
type arrowCell func(dst []byte, row int) ([]byte, error)

func cellWriter(col arrow.Array, name string) (arrowCell, error) {
	switch a := col.(type) {
	case *array.Int8:
		return func(d []byte, i int) ([]byte, error) { return strconv.AppendInt(d, int64(a.Value(i)), 10), nil }, nil
	case *array.Int16:
		return func(d []byte, i int) ([]byte, error) { return strconv.AppendInt(d, int64(a.Value(i)), 10), nil }, nil
	case *array.Int32:
		return func(d []byte, i int) ([]byte, error) { return strconv.AppendInt(d, int64(a.Value(i)), 10), nil }, nil
	case *array.Int64:
		return func(d []byte, i int) ([]byte, error) { return strconv.AppendInt(d, a.Value(i), 10), nil }, nil
	case *array.Uint8:
		return func(d []byte, i int) ([]byte, error) { return strconv.AppendUint(d, uint64(a.Value(i)), 10), nil }, nil
	case *array.Uint16:
		return func(d []byte, i int) ([]byte, error) { return strconv.AppendUint(d, uint64(a.Value(i)), 10), nil }, nil
	case *array.Uint32:
		return func(d []byte, i int) ([]byte, error) { return strconv.AppendUint(d, uint64(a.Value(i)), 10), nil }, nil
	case *array.Uint64:
		return func(d []byte, i int) ([]byte, error) { return strconv.AppendUint(d, a.Value(i), 10), nil }, nil
	case *array.Float64:
		return func(d []byte, i int) ([]byte, error) {
			f := a.Value(i)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return d, errs.New(errs.Format, "column %q holds a non-finite float64, which JSON cannot represent", name)
			}
			return append(d, stream.MustMarshal(f).Bytes()...), nil
		}, nil
	case *array.String:
		return func(d []byte, i int) ([]byte, error) { return appendJSONString(d, a.Value(i)), nil }, nil
	case *array.Boolean:
		return func(d []byte, i int) ([]byte, error) { return strconv.AppendBool(d, a.Value(i)), nil }, nil
	case *array.Binary:
		return func(d []byte, i int) ([]byte, error) {
			d = append(d, '"')
			d = base64.StdEncoding.AppendEncode(d, a.Value(i))
			return append(d, '"'), nil
		}, nil
	case *array.Decimal128:
		scale := int(a.DataType().(*arrow.Decimal128Type).Scale)
		return func(d []byte, i int) ([]byte, error) {
			s := a.Value(i).BigInt().String()
			neg := strings.HasPrefix(s, "-")
			s = strings.TrimPrefix(s, "-")
			if len(s) <= scale {
				s = strings.Repeat("0", scale-len(s)+1) + s
			}
			if neg {
				d = append(d, '-')
			}
			d = append(d, s[:len(s)-scale]...)
			if scale > 0 {
				d = append(d, '.')
				d = append(d, s[len(s)-scale:]...)
			}
			return d, nil
		}, nil
	case *array.Timestamp:
		ts := a.DataType().(*arrow.TimestampType)
		if ts.TimeZone != "UTC" {
			return nil, errs.New(errs.Unsupported, "column %q: timestamps without the UTC zone (zone %q) cannot be converted exactly", name, ts.TimeZone)
		}
		layout := map[arrow.TimeUnit]string{arrow.Second: "2006-01-02T15:04:05Z", arrow.Millisecond: "2006-01-02T15:04:05.000Z",
			arrow.Microsecond: "2006-01-02T15:04:05.000000Z", arrow.Nanosecond: "2006-01-02T15:04:05.000000000Z"}[ts.Unit]
		unit := ts.Unit
		return func(d []byte, i int) ([]byte, error) {
			t := a.Value(i).ToTime(unit).UTC()
			if y := t.Year(); y < 0 || y > 9999 {
				return d, errs.New(errs.Format, "column %q holds a timestamp outside the RFC 3339 year range", name)
			}
			d = append(d, '"')
			d = t.AppendFormat(d, layout)
			return append(d, '"'), nil
		}, nil
	case *array.Date32:
		return func(d []byte, i int) ([]byte, error) {
			t := time.Unix(int64(a.Value(i))*86400, 0).UTC()
			if y := t.Year(); y < 0 || y > 9999 {
				return d, errs.New(errs.Format, "column %q holds a date outside the years 0000-9999", name)
			}
			d = append(d, '"')
			d = t.AppendFormat(d, "2006-01-02")
			return append(d, '"'), nil
		}, nil
	}
	return nil, errs.New(errs.Unsupported, "column %q has the Arrow type %s, which std:arrow-to-ndjson cannot convert exactly", name, col.DataType()).
		WithHint("supported types: %s", arrowTypeList)
}

// std:arrow-to-ndjson — Arrow IPC stream → records, one object per row.
// State: one record batch.
func runFromArrow(ctx context.Context, n *adapter.Node, nio *adapter.IO) (err error) {
	src := &batchReader{ctx: ctx, r: nio.In("in")}
	out := nio.Out("out")
	var bad func(cause any) error
	defer func() { // the decoder must never take the runner down on hostile input
		if r := recover(); r != nil {
			err = bad(r)
		}
	}()
	guard := &ipcGuard{r: bufio.NewReaderSize(src, 64<<10)}
	bad = func(cause any) error {
		if src.err != nil && src.err != io.EOF {
			return src.err // the upstream failure, not a format problem
		}
		if guard.err != nil {
			return guard.err
		}
		return errs.New(errs.Format, "input is not a valid Arrow IPC stream: %v", cause)
	}
	rd, rerr := ipc.NewReader(guard)
	if rerr != nil {
		return bad(rerr)
	}
	defer rd.Release()
	names := make([][]byte, rd.Schema().NumFields())
	seen := map[string]bool{}
	for i, f := range rd.Schema().Fields() {
		if seen[f.Name] {
			return errs.New(errs.Format, "the Arrow schema has two columns named %q; a JSON object cannot hold both", f.Name)
		}
		seen[f.Name] = true
		names[i] = append(appendJSONString(nil, f.Name), ':')
	}
	for rd.Next() {
		rec := rd.RecordBatch()
		cells := make([]arrowCell, rec.NumCols())
		for i := range cells {
			c, err := cellWriter(rec.Column(i), rec.ColumnName(i))
			if err != nil {
				return err
			}
			cells[i] = c
		}
		rows := int(rec.NumRows())
		for from := 0; from < rows; from += stream.MaxBatchItems {
			to := min(rows, from+stream.MaxBatchItems)
			var buf []byte
			ends := make([]int, 0, to-from)
			for r := from; r < to; r++ {
				buf = append(buf, '{')
				for i, cell := range cells {
					if i > 0 {
						buf = append(buf, ',')
					}
					buf = append(buf, names[i]...)
					if rec.Column(i).IsNull(r) {
						buf = append(buf, "null"...)
						continue
					}
					if buf, err = cell(buf, r); err != nil {
						return err
					}
				}
				buf = append(buf, '}')
				ends = append(ends, len(buf))
			}
			if err := out.Write(ctx, sliceBatch(buf, ends)); err != nil {
				return err
			}
		}
	}
	if rerr := rd.Err(); rerr != nil && rerr != io.EOF {
		return bad(rerr)
	}
	if guard.err != nil {
		return guard.err
	}
	return nil
}

// Limits std:arrow-to-ndjson enforces on an (untrusted) IPC stream before the
// Arrow decoder sees it; the decoder allocates what a message header claims.
const (
	MaxArrowMetadataBytes = 16 << 20  // one message's metadata
	MaxArrowMessageBytes  = 256 << 20 // one message's body (a record batch)
)

// ipcGuard passes an Arrow IPC stream through while validating its framing:
// continuation markers, bounded metadata and body sizes, only schema and
// uncompressed record-batch messages. It is what keeps a hostile stream from
// making the decoder allocate terabytes or inflate a compression bomb.
type ipcGuard struct {
	r    *bufio.Reader
	head []byte // validated prefix+metadata not yet handed out
	body int64  // body bytes still to pass through
	seen int    // messages seen
	end  bool
	err  error
}

func (g *ipcGuard) fail(code errs.Code, format string, args ...any) error {
	g.err = errs.New(code, format, args...)
	return g.err
}

func (g *ipcGuard) Read(p []byte) (int, error) {
	for {
		switch {
		case g.err != nil:
			return 0, g.err
		case len(g.head) > 0:
			n := copy(p, g.head)
			g.head = g.head[n:]
			return n, nil
		case g.body > 0:
			if int64(len(p)) > g.body {
				p = p[:g.body]
			}
			n, err := g.r.Read(p)
			g.body -= int64(n)
			if err == io.EOF {
				return n, g.fail(errs.Format, "the Arrow IPC stream is truncated inside a message body")
			}
			return n, err
		case g.end:
			return 0, io.EOF
		}
		if err := g.next(); err != nil {
			return 0, err
		}
	}
}

// next reads and validates one message header.
func (g *ipcGuard) next() (err error) {
	var prefix [8]byte
	if _, rerr := io.ReadFull(g.r, prefix[:]); rerr != nil {
		switch {
		case rerr == io.EOF && g.seen > 0:
			g.end = true // a stream may end without the optional end-of-stream marker
			return nil
		case rerr == io.EOF:
			return g.fail(errs.Format, "input is empty: an Arrow IPC stream starts with a schema message")
		case rerr == io.ErrUnexpectedEOF:
			return g.fail(errs.Format, "the Arrow IPC stream is truncated inside a message header")
		}
		return rerr
	}
	if binary.LittleEndian.Uint32(prefix[:4]) != 0xFFFFFFFF {
		return g.fail(errs.Format, "input is not an Arrow IPC stream (no continuation marker at message %d)", g.seen+1)
	}
	size := int32(binary.LittleEndian.Uint32(prefix[4:]))
	if size == 0 { // end-of-stream marker
		g.head, g.end = append(g.head[:0], prefix[:]...), true
		return nil
	}
	if size < 0 || size > MaxArrowMetadataBytes {
		return g.fail(errs.Format, "Arrow message %d declares %d bytes of metadata (limit %d)", g.seen+1, size, MaxArrowMetadataBytes)
	}
	meta := make([]byte, 8+int(size))
	copy(meta, prefix[:])
	if _, rerr := io.ReadFull(g.r, meta[8:]); rerr != nil {
		if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
			return g.fail(errs.Format, "the Arrow IPC stream is truncated inside message metadata")
		}
		return rerr
	}
	defer func() { // out-of-range offsets in a corrupt flatbuffer
		if recover() != nil {
			err = g.fail(errs.Format, "Arrow message %d has corrupt metadata", g.seen+1)
		}
	}()
	fb := meta[8:]
	field := func(table uint32, index int) uint32 { // position of a table field, 0 if absent
		vt := table - uint32(int32(binary.LittleEndian.Uint32(fb[table:])))
		if off := uint32(4 + 2*index); off+2 <= uint32(binary.LittleEndian.Uint16(fb[vt:])) {
			if rel := uint32(binary.LittleEndian.Uint16(fb[vt+off:])); rel != 0 {
				return table + rel
			}
		}
		return 0
	}
	msg := binary.LittleEndian.Uint32(fb)
	var kind byte
	if pos := field(msg, 1); pos != 0 {
		kind = fb[pos]
	}
	var bodyLen int64
	if pos := field(msg, 3); pos != 0 {
		bodyLen = int64(binary.LittleEndian.Uint64(fb[pos:]))
	}
	switch kind {
	case 1: // Schema
		if g.seen != 0 {
			return g.fail(errs.Format, "Arrow message %d is a second schema", g.seen+1)
		}
	case 3: // RecordBatch
		if g.seen == 0 {
			return g.fail(errs.Format, "the Arrow IPC stream does not start with a schema message")
		}
		pos := field(msg, 2)
		if pos == 0 {
			return g.fail(errs.Format, "Arrow message %d has no header", g.seen+1)
		}
		if batch := pos + binary.LittleEndian.Uint32(fb[pos:]); field(batch, 3) != 0 {
			return g.fail(errs.Unsupported, "the Arrow IPC stream uses compressed record batches, which std:arrow-to-ndjson does not accept (write it without LZ4/ZSTD buffer compression)")
		}
	case 2:
		return g.fail(errs.Unsupported, "the Arrow IPC stream contains dictionary batches; dictionary-encoded columns are not supported")
	default:
		return g.fail(errs.Format, "Arrow message %d has the unknown header type %d", g.seen+1, kind)
	}
	if bodyLen < 0 || bodyLen > MaxArrowMessageBytes {
		return g.fail(errs.Resource, "Arrow message %d declares a body of %d bytes (limit %d); write the stream with smaller record batches", g.seen+1, bodyLen, int64(MaxArrowMessageBytes))
	}
	g.seen++
	g.head, g.body = meta, bodyLen
	return nil
}
