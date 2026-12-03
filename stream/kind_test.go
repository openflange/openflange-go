package stream

import "testing"

func TestKinds(t *testing.T) {
	for _, k := range []Kind{Records, Values, Batches, Windows, Text, Binary} {
		if !k.Valid() {
			t.Errorf("%s must be valid", k)
		}
	}
	for _, k := range []Kind{"", "record", "RECORDS", "json"} {
		if k.Valid() {
			t.Errorf("%q must be invalid", k)
		}
	}
	for k, want := range map[Kind]bool{Records: true, Values: true, Windows: true, Text: false, Binary: false, Batches: false} {
		if k.JSONLines() != want {
			t.Errorf("%s.JSONLines() = %v", k, k.JSONLines())
		}
	}
	for k, want := range map[Kind]string{Records: MediaNDJSON, Values: MediaNDJSON, Windows: MediaWindows, Text: MediaText, Binary: MediaBinary, Batches: MediaArrow} {
		if got := DefaultMediaType(k); got != want {
			t.Errorf("DefaultMediaType(%s) = %q, want %q", k, got, want)
		}
	}
}

func TestMediaTypes(t *testing.T) {
	for in, want := range map[string]string{
		"application/x-ndjson":       MediaNDJSON,
		"Application/X-NDJSON":       MediaNDJSON,
		"application/jsonl":          MediaJSONL,
		"text/plain":                 MediaText,
		"text/plain; charset=UTF-8":  MediaText,
		"TEXT/PLAIN;charset=utf-8":   MediaText,
		"text/csv":                   MediaCSV,
		" application/octet-stream ": MediaBinary,
		`application/x-ndjson; profile="openflange-windows"`: MediaWindows,
		`application/x-ndjson;profile=openflange-windows`:    MediaWindows,
	} {
		got, err := NormalizeMediaType(in)
		if err != nil || got != want {
			t.Errorf("NormalizeMediaType(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "nonsense", "a/b/c", "text/", "/plain", "text/plain; charset"} {
		if _, err := NormalizeMediaType(bad); err == nil {
			t.Errorf("NormalizeMediaType(%q) must fail", bad)
		}
	}
	if CanonicalMediaType("application/JSONL") != MediaNDJSON {
		t.Error("jsonl alias must fold")
	}
	if CanonicalMediaType("text/csv") != MediaCSV {
		t.Error("csv canonical")
	}
	for mt, want := range map[string]bool{MediaNDJSON: true, MediaJSONL: true, MediaWindows: true, MediaText: false, MediaCSV: false, MediaArrow: false, MediaBinary: false} {
		if JSONLinesMedia(mt) != want {
			t.Errorf("JSONLinesMedia(%q) = %v", mt, !want)
		}
	}
}

func TestNegotiate(t *testing.T) {
	cases := []struct {
		prod, cons []string
		mt, conv   string
		ok         bool
	}{
		{[]string{MediaNDJSON}, []string{MediaNDJSON}, MediaNDJSON, "", true},
		{[]string{MediaNDJSON, MediaArrow}, []string{MediaArrow, MediaNDJSON}, MediaArrow, "", true},
		{[]string{MediaArrow, MediaNDJSON}, []string{MediaNDJSON, MediaArrow}, MediaNDJSON, "", true},
		{[]string{MediaJSONL}, []string{MediaNDJSON}, MediaNDJSON, ConvJSONLAlias, true},
		{[]string{MediaNDJSON}, []string{MediaJSONL}, "", ConvJSONLAlias, true},
		{[]string{MediaJSONL}, []string{MediaJSONL}, MediaJSONL, "", true},
		{[]string{MediaCSV}, []string{MediaNDJSON}, "", "", false},
		{[]string{MediaNDJSON}, []string{MediaArrow}, "", "", false},
		{[]string{MediaText}, []string{MediaBinary}, "", "", false},
		{[]string{MediaWindows}, []string{MediaNDJSON}, "", "", false},
		{[]string{"text/plain"}, []string{"text/plain; charset=utf-8"}, MediaText, "", true},
	}
	for _, c := range cases {
		mt, conv, ok := Negotiate(c.prod, c.cons)
		if ok != c.ok || conv != c.conv || (c.mt != "" && mt != c.mt) {
			t.Errorf("Negotiate(%v, %v) = %q, %q, %v; want %q, %q, %v", c.prod, c.cons, mt, conv, ok, c.mt, c.conv, c.ok)
		}
		if ok && mt == "" {
			t.Errorf("Negotiate(%v, %v) ok without a media type", c.prod, c.cons)
		}
	}
}
