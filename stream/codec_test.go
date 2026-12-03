package stream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"unicode/utf8"

	"github.com/openflange/openflange-go/errs"
)

func decodeAll(t *testing.T, mt, src string) ([]string, error) {
	t.Helper()
	items, err := ReadAll(bg, NewDecoder(mt, strings.NewReader(src)))
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.String()
	}
	return out, err
}

func TestNDJSONDecode(t *testing.T) {
	got, err := decodeAll(t, MediaNDJSON, "{\"a\":1}\n"+bigInt+"\n\"x\"\n[1, 2]\n"+bigDec)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`{"a":1}`, bigInt, `"x"`, `[1, 2]`, bigDec}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Errorf("got %q", got)
	}
	for _, mt := range []string{MediaJSONL, MediaWindows, "application/x-ndjson"} {
		if got, err := decodeAll(t, mt, "1\n2\n"); err != nil || len(got) != 2 {
			t.Errorf("%s: %v %v", mt, got, err)
		}
	}
	if got, err := decodeAll(t, MediaNDJSON, ""); err != nil || len(got) != 0 {
		t.Errorf("empty input: %v %v", got, err)
	}
	if got, err := decodeAll(t, MediaNDJSON, "1"); err != nil || len(got) != 1 {
		t.Errorf("missing final newline: %v %v", got, err)
	}
}

func TestNDJSONDecodeErrors(t *testing.T) {
	for name, tc := range map[string]struct{ src, contains string }{
		"blank line":           {"1\n\n2\n", "line 2: blank"},
		"whitespace-only line": {"1\n   \n2\n", "line 2: blank"},
		"leading blank":        {"\n1\n", "line 1: blank"},
		"trailing blank":       {"1\n\n", "line 2: blank"},
		"BOM":                  {"\xEF\xBB\xBF{\"a\":1}\n", "byte order mark"},
		"invalid JSON":         {"1\n{\"a\":\n", "line 2"},
		"two values":           {"1 2\n", "line 1"},
		"invalid UTF-8":        {"\"ok\"\n\"\xff\xfe\"\n", "line 2"},
		"bare word":            {"hello\n", "line 1"},
		"truncated last line":  {"1\n{\"a\"", "line 2"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeAll(t, MediaNDJSON, tc.src)
			e := errs.As(err, "")
			if e == nil || e.Code != errs.Format || !strings.Contains(e.Message, tc.contains) {
				t.Fatalf("got %v, want E_FORMAT containing %q", err, tc.contains)
			}
		})
	}
}

func TestNDJSONLongLinesAndBatching(t *testing.T) {
	long := `"` + strings.Repeat("x", 3*ChunkBytes+17) + `"`
	got, err := decodeAll(t, MediaNDJSON, long+"\n1\n"+long)
	if err != nil || len(got) != 3 || got[0] != long || got[2] != long || got[1] != "1" {
		t.Fatalf("long lines: %d items, %v", len(got), err)
	}
	var sb strings.Builder
	for i := 0; i < 1000; i++ {
		sb.WriteString("1\n")
	}
	r := NewNDJSONReader(strings.NewReader(sb.String()))
	total := 0
	for {
		b, err := r.Read(bg)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if b.Len() == 0 || b.Len() > MaxBatchItems {
			t.Fatalf("batch size %d", b.Len())
		}
		total += b.Len()
	}
	if total != 1000 {
		t.Errorf("total %d", total)
	}
	if _, err := r.Read(bg); err != io.EOF {
		t.Errorf("EOF must be sticky: %v", err)
	}
	// one byte at a time: items still come out whole
	items, err := ReadAll(bg, NewNDJSONReader(iotest.OneByteReader(strings.NewReader("{\"a\":1}\n[2]\n"))))
	if err != nil || len(items) != 2 || items[1].String() != "[2]" {
		t.Errorf("one-byte reader: %v %v", items, err)
	}
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if _, err := NewNDJSONReader(strings.NewReader("1\n")).Read(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled: %v", err)
	}
	if _, err := ReadAll(bg, NewNDJSONReader(iotest.ErrReader(errors.New("disk")))); errs.CodeOf(err) != errs.Runtime {
		t.Errorf("read failure: %v", err)
	}
}

// A slow producer's first line is forwarded without waiting for more input.
func TestNDJSONPromptDelivery(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	r := NewNDJSONReader(pr)
	go pw.Write([]byte("1\n"))
	b, err := r.Read(bg)
	if err != nil || b.Len() != 1 {
		t.Fatalf("got %v %v", b, err)
	}
}

type countWriter struct {
	bytes.Buffer
	writes int
}

func (c *countWriter) Write(p []byte) (int, error) { c.writes++; return c.Buffer.Write(p) }

func TestNDJSONEncode(t *testing.T) {
	var w countWriter
	enc := NewEncoder(MediaNDJSON, &w)
	if err := enc.Write(bg, BatchOf(Raw([]byte(`{"a":1}`)), Raw([]byte(bigInt)))); err != nil {
		t.Fatal(err)
	}
	if err := enc.Write(bg, BatchOf(String("x"))); err != nil {
		t.Fatal(err)
	}
	if got := w.String(); got != "{\"a\":1}\n"+bigInt+"\n\"x\"\n" {
		t.Errorf("got %q", got)
	}
	if w.writes != 2 {
		t.Errorf("%d writes, want one per batch", w.writes)
	}
	if err := NewNDJSONWriter(iotest.TruncateWriter(failWriter{}, 0)).Write(bg, BatchOf(num(1))); err != nil {
		t.Errorf("truncate writer: %v", err)
	}
	if err := NewNDJSONWriter(failWriter{}).Write(bg, BatchOf(num(1))); err == nil {
		t.Error("write errors must surface")
	}
	// round trip is byte-exact
	src := "{ \"a\" : 1.50 }\n" + bigDec + "\n"
	var out bytes.Buffer
	if _, err := Copy(bg, NewEncoder(MediaJSONL, &out), NewDecoder(MediaNDJSON, strings.NewReader(src))); err != nil || out.String() != src {
		t.Errorf("round trip: %q %v", out.String(), err)
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("full") }

func TestTextAndBinary(t *testing.T) {
	text := strings.Repeat("héllo wörld ✓ 🙂 ", 9000) // > 2 chunks, multi-byte runes on chunk borders
	for _, r := range []io.Reader{strings.NewReader(text), iotest.OneByteReader(strings.NewReader(text[:2000])), iotest.HalfReader(strings.NewReader(text))} {
		items, err := ReadAll(bg, NewDecoder(MediaText, r))
		if err != nil {
			t.Fatal(err)
		}
		var sb strings.Builder
		for _, it := range items {
			if !utf8.Valid(it.Bytes()) {
				t.Fatal("a text chunk split a UTF-8 sequence")
			}
			if it.Len() == 0 {
				t.Fatal("empty chunk")
			}
			sb.WriteString(it.String())
		}
		if !strings.HasPrefix(text, sb.String()) || sb.Len() < 2000 {
			t.Fatalf("text does not round trip (%d bytes)", sb.Len())
		}
	}
	if _, err := decodeAll(t, MediaText, "ok \xff\xfe bad"); errs.CodeOf(err) != errs.Format {
		t.Errorf("invalid UTF-8 text: %v", err)
	}
	if _, err := decodeAll(t, MediaText, "truncated \xe2\x9c"); errs.CodeOf(err) != errs.Format {
		t.Errorf("truncated rune at EOF: %v", err)
	}
	bin := string([]byte{0, 0xff, 0xfe, '\n', '\n', 0x80})
	got, err := decodeAll(t, MediaBinary, bin)
	if err != nil || strings.Join(got, "") != bin {
		t.Errorf("binary: %q %v", got, err)
	}
	if got, err := decodeAll(t, MediaText, ""); err != nil || len(got) != 0 {
		t.Errorf("empty text: %v %v", got, err)
	}
	var out bytes.Buffer
	enc := NewEncoder(MediaText, &out)
	enc.Write(bg, BatchOf(Raw([]byte("a\n")), Raw([]byte("b"))))
	if out.String() != "a\nb" {
		t.Errorf("text encoder must concatenate chunks verbatim: %q", out.String())
	}
}

func TestCSVDecode(t *testing.T) {
	got, err := ReadAll(bg, NewCSVDecoder(strings.NewReader("name,age\nAda,36\n\"Smith, J\",\"4\"\"2\"\n"), CSVOptions{Header: true}))
	if err != nil || len(got) != 2 {
		t.Fatalf("%v %v", got, err)
	}
	if got[0].String() != `{"name":"Ada","age":"36"}` || got[1].String() != `{"name":"Smith, J","age":"4\"2"}` {
		t.Errorf("values are strings in header order: %v", got)
	}
	got, err = ReadAll(bg, NewCSVDecoder(strings.NewReader("a;b\n1;2\n"), CSVOptions{Delimiter: ';'}))
	if err != nil || len(got) != 2 || got[0].String() != `["a","b"]` || got[1].String() != `["1","2"]` {
		t.Errorf("no header: %v %v", got, err)
	}
	if got, err := ReadAll(bg, NewCSVDecoder(strings.NewReader("a,b\n"), CSVOptions{Header: true})); err != nil || len(got) != 0 {
		t.Errorf("header only: %v %v", got, err)
	}
	if got, err := ReadAll(bg, NewCSVDecoder(strings.NewReader(""), CSVOptions{Header: true})); err != nil || len(got) != 0 {
		t.Errorf("empty: %v %v", got, err)
	}
	if got, err := ReadAll(bg, NewCSVDecoder(strings.NewReader("\uFEFFa,b\n1,2\n"), CSVOptions{Header: true})); err != nil || got[0].String() != `{"a":"1","b":"2"}` {
		t.Errorf("BOM before the header is stripped: %v %v", got, err)
	}
	for name, src := range map[string]string{
		"ragged row":       "a,b\n1\n",
		"duplicate column": "a,a\n1,2\n",
		"bare quote":       "a,b\n1,x\"y\n",
		"unterminated":     "a,b\n\"1,2\n",
	} {
		if _, err := ReadAll(bg, NewCSVDecoder(strings.NewReader(src), CSVOptions{Header: true})); errs.CodeOf(err) != errs.Format {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestCSVEncode(t *testing.T) {
	e := NewCSVEncoder(CSVOptions{Header: true})
	out, err := e.Encode(BatchOf(Raw([]byte(`{"b":"x,y","a":`+bigInt+`,"t":true,"n":null}`)), Raw([]byte(`{"a":1.50,"b":"q\"q","t":false,"n":"z"}`))))
	if err != nil {
		t.Fatal(err)
	}
	want := "b,a,t,n\n\"x,y\"," + bigInt + ",true,\n\"q\"\"q\",1.50,false,z\n"
	if out.String() != want {
		t.Errorf("got %q\nwant %q", out.String(), want)
	}
	more, err := e.Encode(BatchOf(Raw([]byte(`{"a":2,"b":"c","t":true,"n":null}`))))
	if err != nil || more.String() != "c,2,true,\n" {
		t.Errorf("the header is written once: %q %v", more.String(), err)
	}
	f := NewCSVEncoder(CSVOptions{Fields: []string{"y", "x", "missing"}, Delimiter: '\t'})
	out, err = f.Encode(BatchOf(Raw([]byte(`{"x":1,"y":2,"z":3}`))))
	if err != nil || out.String() != "2\t1\t\n" {
		t.Errorf("explicit fields: %q %v", out.String(), err)
	}
	arr := NewCSVEncoder(CSVOptions{})
	out, err = arr.Encode(BatchOf(Raw([]byte(`["a",1,null,true]`))))
	if err != nil || out.String() != "a,1,,true\n" {
		t.Errorf("array rows: %q %v", out.String(), err)
	}
	if _, err := NewCSVEncoder(CSVOptions{}).Encode(BatchOf(Raw([]byte(`"scalar"`)))); errs.CodeOf(err) != errs.Format {
		t.Errorf("scalar item: %v", err)
	}
	// encode → decode round trip keeps strings
	dec, err := ReadAll(bg, NewCSVDecoder(strings.NewReader(want), CSVOptions{Header: true}))
	if err != nil || dec[1].String() != `{"b":"q\"q","a":"1.50","t":"false","n":"z"}` {
		t.Errorf("round trip: %v %v", dec, err)
	}
}

func TestWindowFrames(t *testing.T) {
	w := Window{Meta: WindowMeta{Index: 3, Partition: []byte(`"eu"`), Start: 6, End: 9, Final: true, Partial: true},
		Items: []Item{Raw([]byte(bigInt)), Raw([]byte(`{"a":1}`))}}
	frame := w.Frame()
	if got := frame.String(); got != `{"window":{"index":3,"partition":"eu","start":6,"end":9,"final":true,"partial":true},"items":[`+bigInt+`,{"a":1}]}` {
		t.Errorf("frame = %s", got)
	}
	if _, err := ParseJSON(frame.Bytes()); err != nil {
		t.Errorf("a frame must be one JSON value: %v", err)
	}
	back, err := ParseWindow(frame)
	if err != nil {
		t.Fatal(err)
	}
	if back.Meta.Index != 3 || string(back.Meta.Partition) != `"eu"` || !back.Meta.Final || !back.Meta.Partial || back.Meta.Start != 6 || back.Meta.End != 9 {
		t.Errorf("meta: %+v", back.Meta)
	}
	if len(back.Items) != 2 || back.Items[0].String() != bigInt {
		t.Errorf("items must keep their literals: %v", back.Items)
	}
	empty := Window{}.Frame()
	if empty.String() != `{"window":{"index":0,"partition":null,"start":0,"end":0,"final":false,"partial":false},"items":[]}` {
		t.Errorf("empty frame = %s", empty)
	}
	if w, err := ParseWindow(empty); err != nil || len(w.Items) != 0 {
		t.Errorf("empty frame round trip: %v", err)
	}
	for _, bad := range []string{`{"a":1}`, `[1]`, `{"window":{}}`, `{"items":[]}`, `"x"`, `{"window":null,"items":[]}`} {
		if _, err := ParseWindow(Raw([]byte(bad))); errs.CodeOf(err) != errs.Format {
			t.Errorf("ParseWindow(%s): %v", bad, err)
		}
	}
}
