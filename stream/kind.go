package stream

import (
	"mime"
	"sort"
	"strings"

	"github.com/openflange/openflange-go/errs"
)

// Kind is a port kind.
type Kind string

// Port kinds of the v0.1 baseline.
const (
	Records Kind = "records"
	Values  Kind = "values"
	Batches Kind = "batches"
	Windows Kind = "windows"
	Text    Kind = "text"
	Binary  Kind = "binary"
)

// Valid reports whether k is a known kind.
func (k Kind) Valid() bool {
	switch k {
	case Records, Values, Batches, Windows, Text, Binary:
		return true
	}
	return false
}

// JSONLines reports whether items of this kind are JSON values (one per
// NDJSON line) rather than opaque chunks.
func (k Kind) JSONLines() bool { return k == Records || k == Values || k == Windows }

// Canonical media types.
const (
	MediaNDJSON  = "application/x-ndjson"
	MediaJSONL   = "application/jsonl" // alias of MediaNDJSON
	MediaWindows = `application/x-ndjson; profile="openflange-windows"`
	MediaArrow   = "application/vnd.apache.arrow.stream"
	MediaText    = "text/plain; charset=utf-8"
	MediaBinary  = "application/octet-stream"
	MediaCSV     = "text/csv"
)

// DefaultMediaType returns the default media type of a port kind.
func DefaultMediaType(k Kind) string {
	switch k {
	case Records, Values:
		return MediaNDJSON
	case Windows:
		return MediaWindows
	case Batches:
		return MediaArrow
	case Text:
		return MediaText
	}
	return MediaBinary
}

// NormalizeMediaType parses and canonicalises a media type: lower-case type,
// sorted parameters, text/plain defaulting to charset=utf-8. The jsonl alias is
// NOT folded here (see CanonicalMediaType) so that plans can show the
// conversion.
func NormalizeMediaType(s string) (string, error) {
	t, params, err := mime.ParseMediaType(s)
	if err != nil {
		return "", errs.New(errs.Media, "invalid media type %q: %v", s, err)
	}
	if t == "text/plain" && params["charset"] == "" {
		params["charset"] = "utf-8"
	}
	if cs, ok := params["charset"]; ok {
		params["charset"] = strings.ToLower(cs)
	}
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(t)
	for _, k := range keys {
		v := params[k]
		if k == "profile" {
			b.WriteString(`; profile="` + v + `"`)
		} else {
			b.WriteString("; " + k + "=" + v)
		}
	}
	return b.String(), nil
}

// CanonicalMediaType normalises s and folds aliases (application/jsonl →
// application/x-ndjson). Invalid input is returned lower-cased.
func CanonicalMediaType(s string) string {
	n, err := NormalizeMediaType(s)
	if err != nil {
		return strings.ToLower(strings.TrimSpace(s))
	}
	if n == MediaJSONL || strings.HasPrefix(n, MediaJSONL+";") {
		n = MediaNDJSON + strings.TrimPrefix(n, MediaJSONL)
	}
	return n
}

// Conversion names used in execution plans.
const (
	ConvJSONLAlias       = "jsonl-alias"        // application/jsonl ↔ application/x-ndjson (identity)
	ConvWindowsAsRecords = "windows-as-records" // window frames consumed as plain NDJSON records (identity)
)

// Negotiate picks the media type for an edge. It returns the consumer's most
// preferred type that the producer can emit, plus the name of the lossless
// conversion that makes them agree ("" when identical). ok=false means there
// is no common media type and no lossless conversion (E_MEDIA).
func Negotiate(producer, consumer []string) (mediaType, conversion string, ok bool) {
	for _, c := range consumer {
		cn, err := NormalizeMediaType(c)
		if err != nil {
			continue
		}
		for _, p := range producer {
			pn, err := NormalizeMediaType(p)
			if err != nil {
				continue
			}
			if pn == cn {
				return cn, "", true
			}
		}
	}
	for _, c := range consumer {
		cc := CanonicalMediaType(c)
		for _, p := range producer {
			pc := CanonicalMediaType(p)
			if pc == cc {
				return cc, ConvJSONLAlias, true
			}
			if pc == MediaWindows && cc == MediaNDJSON {
				return MediaNDJSON, ConvWindowsAsRecords, true
			}
		}
	}
	return "", "", false
}

// JSONLinesMedia reports whether a media type is an NDJSON family type.
func JSONLinesMedia(mediaType string) bool {
	c := CanonicalMediaType(mediaType)
	return c == MediaNDJSON || strings.HasPrefix(c, MediaNDJSON+";")
}
