//go:build !openflange_noarrow

package std_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/std"
)

func arrowSchema(fields ...[3]any) map[string]any {
	var list []any
	for _, f := range fields {
		m := map[string]any{"name": f[0], "type": f[1]}
		if f[2] != nil {
			m["nullable"] = f[2]
		}
		list = append(list, m)
	}
	return map[string]any{"fields": list}
}

// toArrow runs std:ndjson-to-arrow and returns the IPC stream bytes.
func toArrow(t *testing.T, schema map[string]any, batchSize int, lines ...string) ([]byte, result) {
	t.Helper()
	r := run(t, tc{pipe: "ndjson-to-arrow", params: map[string]any{"schema": schema, "batchSize": batchSize}, in: in(lines...)})
	return []byte(strings.Join(r.out["out"], "")), r
}

func fromArrow(t *testing.T, data []byte) result {
	t.Helper()
	return run(t, tc{pipe: "arrow-to-ndjson", in: map[string]string{"in": string(data)}})
}

func TestArrowAvailable(t *testing.T) {
	if !std.ArrowAvailable {
		t.Fatal("this build should include Arrow support")
	}
}

func TestArrowRoundTrip(t *testing.T) {
	schema := arrowSchema(
		[3]any{"i", "int64", false}, [3]any{"u", "uint64", nil}, [3]any{"small", "int8", nil}, [3]any{"f", "float64", nil},
		[3]any{"s", "utf8", nil}, [3]any{"b", "bool", nil}, [3]any{"bin", "binary", nil}, [3]any{"d", "decimal128(38,10)", nil},
		[3]any{"ts", "timestamp[us, UTC]", nil}, [3]any{"ns", "timestamp[ns, UTC]", nil}, [3]any{"day", "date32", nil})
	rows := []string{
		`{"i":9223372036854775807,"u":18446744073709551615,"small":-128,"f":0.1,"s":"héllo \"q\"\n","b":true,"bin":"AAEC/w==","d":1234567890123456789012345678.0123456789,"ts":"2026-12-03T10:20:30.123456Z","ns":"1970-01-01T00:00:00.000000001Z","day":"2026-12-03"}`,
		`{"i":-9223372036854775808,"u":0,"small":127,"f":-1.5e300,"s":"","b":false,"bin":"","d":-0.0000000001,"ts":"1969-12-31T23:59:59.999999Z","ns":"2262-04-11T23:47:16.854775807Z","day":"1969-12-31"}`,
		`{"i":0,"u":null,"small":null,"f":null,"s":null,"b":null,"bin":null,"d":null,"ts":null,"ns":null,"day":null}`,
	}
	for _, batchSize := range []int{1, 2, 1024} {
		data, r := toArrow(t, schema, batchSize, rows...)
		wantOK(t, r)
		back := fromArrow(t, data)
		// float64 comes back as the shortest literal of the same value
		wantLines(t, back, "out", strings.Replace(strings.Join(rows, "\n"), "-1.5e300", "-1.5e+300", 1))
	}

	// missing members of nullable columns become null; value spellings are normalised, values kept
	sch := arrowSchema([3]any{"a", "int64", nil}, [3]any{"f", "float64", nil}, [3]any{"d", "decimal128(10,2)", nil})
	data, r := toArrow(t, sch, 1024, `{"f":1.50,"d":15e-1}`, `{"a":7,"d":2e3,"f":1E3}`, `{"d":0}`)
	wantOK(t, r)
	wantLines(t, fromArrow(t, data), "out", `{"a":null,"f":1.5,"d":1.50}`+"\n"+`{"a":7,"f":1000,"d":2000.00}`+"\n"+`{"a":null,"f":null,"d":0.00}`)

	// an empty input is still a valid stream with the schema and no rows
	data, r = toArrow(t, sch, 1024)
	wantOK(t, r)
	if len(data) == 0 {
		t.Fatal("empty input produced no stream")
	}
	wantLines(t, fromArrow(t, data), "out", "")

	// the bytes are a standard IPC stream: an independent reader agrees
	data, _ = toArrow(t, sch, 2, `{"a":1}`, `{"a":2}`, `{"a":3}`)
	rd, err := ipc.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Release()
	var total, batches int64
	for rd.Next() {
		total += rd.RecordBatch().NumRows()
		batches++
	}
	if total != 3 || batches != 2 || rd.Err() != nil {
		t.Errorf("independent reader saw %d rows in %d batches, err %v", total, batches, rd.Err())
	}
}

func TestArrowRefusesLossyValues(t *testing.T) {
	cases := []struct{ typ, value string }{
		{"int64", `9223372036854775808`}, {"int64", `1.0`}, {"int64", `1e3`}, {"int64", `"1"`}, {"int64", `true`},
		{"int8", `128`}, {"uint8", `-1`}, {"uint64", `18446744073709551616`},
		{"float64", `0.1234567890123456789`}, {"float64", `12345678901234567890123`}, {"float64", `1e400`}, {"float64", `"1.5"`},
		{"utf8", `1`}, {"utf8", `{"a":1}`}, {"bool", `"true"`}, {"bool", `1`},
		{"binary", `"not base64!"`}, {"binary", `"AAE"`}, {"binary", `7`},
		{"decimal128(5,2)", `1.234`}, {"decimal128(5,2)", `1234.5`}, {"decimal128(5,2)", `1e3`}, {"decimal128(5,2)", `"1.5"`},
		{"timestamp[us, UTC]", `"2026-12-03T10:20:30.1234567Z"`}, {"timestamp[us, UTC]", `"2026-12-03T10:20:30+02:00"`},
		{"timestamp[s, UTC]", `"2026-12-03T10:20:30.5Z"`}, {"timestamp[us, UTC]", `"2026-12-03"`}, {"timestamp[us, UTC]", `1700000000`},
		{"timestamp[ns, UTC]", `"2300-01-01T00:00:00Z"`},
		{"date32", `"2026-12-03T00:00:00Z"`}, {"date32", `"03/12/2026"`}, {"date32", `20261203`},
	}
	for _, c := range cases {
		_, r := toArrow(t, arrowSchema([3]any{"v", c.typ, nil}), 1024, `{"v":`+c.value+`}`)
		if r.code != errs.Format {
			t.Errorf("%s <- %s: code %q (%v), want E_FORMAT", c.typ, c.value, r.code, r.err)
		}
	}
	// accepted boundary values of the same types
	for _, c := range []struct{ typ, value string }{{"decimal128(5,2)", `999.99`}, {"decimal128(5,2)", `-0.01`}, {"decimal128(5,2)", `1e2`}, {"float64", `1.7976931348623157e308`}, {"float64", `5e-324`}, {"float64", `-0.0`}, {"int8", `-128`}} {
		if _, r := toArrow(t, arrowSchema([3]any{"v", c.typ, nil}), 1024, `{"v":`+c.value+`}`); r.err != nil {
			t.Errorf("%s <- %s: %v", c.typ, c.value, r.err)
		}
	}
	notNull := arrowSchema([3]any{"v", "int64", false})
	for name, row := range map[string]string{"null in a non-nullable column": `{"v":null}`, "missing non-nullable member": `{}`, "member not in the schema": `{"v":1,"x":2}`, "duplicate member": `{"v":1,"v":2}`, "non-object": `[1]`} {
		if _, r := toArrow(t, notNull, 1024, row); r.code != errs.Format {
			t.Errorf("%s: code %q (%v), want E_FORMAT", name, r.code, r.err)
		}
	}
}

func TestArrowSchemaParameter(t *testing.T) {
	bad := []map[string]any{
		arrowSchema([3]any{"v", "float16", nil}),
		arrowSchema([3]any{"v", "decimal128(39,2)", nil}),
		arrowSchema([3]any{"v", "decimal128(5,6)", nil}),
		arrowSchema([3]any{"v", "timestamp[us, Europe/Zurich]", nil}),
		arrowSchema([3]any{"v", "list<int64>", nil}),
		arrowSchema([3]any{"v", "int64", nil}, [3]any{"v", "utf8", nil}),
		arrowSchema([3]any{"", "int64", nil}),
		{"fields": []any{}},
		{"fields": []any{map[string]any{"name": "v", "type": "int64", "nullable": "yes"}}},
		{"fields": []any{map[string]any{"name": "v", "type": "int64", "metadata": 1}}},
		{"columns": []any{}},
	}
	for i, s := range bad {
		if _, r := toArrow(t, s, 1024, `{}`); r.code != errs.Param {
			t.Errorf("schema %d: code %q (%v), want E_PARAM", i, r.code, r.err)
		}
	}
	if _, r := toArrow(t, arrowSchema([3]any{"v", "int64", nil}), 0, `{}`); r.code != errs.Param {
		t.Errorf("batchSize 0: %v", r.err)
	}
}

func ipcStream(t *testing.T, sch *arrow.Schema, fill func(b *array.RecordBuilder)) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(sch))
	rb := array.NewRecordBuilder(memory.DefaultAllocator, sch)
	defer rb.Release()
	fill(rb)
	rec := rb.NewRecordBatch()
	defer rec.Release()
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestArrowToNDJSONRefusals(t *testing.T) {
	wantCode(t, fromArrow(t, []byte("this is not arrow")), errs.Format)
	wantCode(t, fromArrow(t, nil), errs.Format)

	valid, r := toArrow(t, arrowSchema([3]any{"a", "int64", nil}, [3]any{"s", "utf8", nil}), 2, `{"a":1,"s":"x"}`, `{"a":2,"s":"y"}`, `{"a":3,"s":"z"}`)
	wantOK(t, r)
	// truncated and corrupted streams fail cleanly (never panic, never hang)
	for cut := 1; cut < len(valid)-8; cut += 37 {
		if r := fromArrow(t, valid[:cut]); r.err != nil && r.code != errs.Format {
			t.Errorf("truncated at %d: code %q (%v)", cut, r.code, r.err)
		}
	}
	for pos := 0; pos < len(valid); pos += 23 {
		mut := append([]byte(nil), valid...)
		mut[pos] ^= 0xff
		if r := fromArrow(t, mut); r.err != nil && r.code != errs.Format && r.code != errs.Unsupported && r.code != errs.Resource {
			t.Errorf("corrupted at %d: code %q (%v)", pos, r.code, r.err)
		}
	}

	// compressed record batches are refused (decompression bombs)
	var zbuf bytes.Buffer
	zs := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	zw := ipc.NewWriter(&zbuf, ipc.WithSchema(zs), ipc.WithZstd())
	zb := array.NewRecordBuilder(memory.DefaultAllocator, zs)
	zb.Field(0).(*array.Int64Builder).AppendValues(make([]int64, 1000), nil)
	zrec := zb.NewRecordBatch()
	if err := zw.Write(zrec); err != nil {
		t.Fatal(err)
	}
	zrec.Release()
	zb.Release()
	zw.Close()
	wantCode(t, fromArrow(t, zbuf.Bytes()), errs.Unsupported)

	// column types that cannot be converted exactly are refused, not approximated
	f32 := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Float32, Nullable: true}}, nil)
	wantCode(t, fromArrow(t, ipcStream(t, f32, func(b *array.RecordBuilder) { b.Field(0).(*array.Float32Builder).Append(1.5) })), errs.Unsupported)
	local := arrow.NewSchema([]arrow.Field{{Name: "v", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true}}, nil)
	wantCode(t, fromArrow(t, ipcStream(t, local, func(b *array.RecordBuilder) { b.Field(0).(*array.TimestampBuilder).Append(1) })), errs.Unsupported)
	// non-finite floats have no JSON form
	f64 := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Float64, Nullable: true}}, nil)
	nan := ipcStream(t, f64, func(b *array.RecordBuilder) { b.Field(0).(*array.Float64Builder).Append(bytesNaN()) })
	wantCode(t, fromArrow(t, nan), errs.Format)
	// duplicate column names cannot become one JSON object
	dup := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int64}, {Name: "v", Type: arrow.PrimitiveTypes.Int64}}, nil)
	wantCode(t, fromArrow(t, ipcStream(t, dup, func(b *array.RecordBuilder) {
		b.Field(0).(*array.Int64Builder).Append(1)
		b.Field(1).(*array.Int64Builder).Append(2)
	})), errs.Format)
}

func bytesNaN() float64 {
	var zero float64
	return zero / zero
}
