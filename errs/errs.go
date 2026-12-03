// Package errs defines the structured error model shared by every OpenFlange
// package: a stable baseline code (E_* / W_*), a human message, and an optional
// location (node, port, file, line, YAML path).
package errs

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Code is a stable OpenFlange error or warning code.
type Code string

// Compile-time (validation) codes from the v0.1 baseline.
const (
	Ref         Code = "E_REF"
	Direction   Code = "E_DIRECTION"
	Cycle       Code = "E_CYCLE"
	Duplicate   Code = "E_DUPLICATE"
	Reserved    Code = "E_RESERVED"
	Unconnected Code = "E_UNCONNECTED"
	Param       Code = "E_PARAM"
	Schema      Code = "E_SCHEMA"
	Media       Code = "E_MEDIA"
	Permission  Code = "E_PERMISSION"
	Unsupported Code = "E_UNSUPPORTED"
	Manifest    Code = "E_MANIFEST"
	Path        Code = "E_PATH"
	Attribution Code = "E_ATTRIBUTION"
	Lock        Code = "E_LOCK"
)

// Runtime codes from the v0.1 baseline.
const (
	Runtime   Code = "E_RUNTIME"
	Format    Code = "E_FORMAT"
	Cancelled Code = "E_CANCELLED"
	Timeout   Code = "E_TIMEOUT"
	Resource  Code = "E_RESOURCE"
	Protocol  Code = "E_PROTOCOL"
)

// Warning codes.
const (
	WarnSchema Code = "W_SCHEMA"
)

// Error is the structured error `{code, message, node?, port?, details?}`
// extended with a source location for validation errors.
type Error struct {
	Code    Code           `json:"code"`
	Message string         `json:"message"`
	Node    string         `json:"node,omitempty"`
	Port    string         `json:"port,omitempty"`
	File    string         `json:"file,omitempty"`
	Line    int            `json:"line,omitempty"`
	Column  int            `json:"column,omitempty"`
	Path    string         `json:"path,omitempty"` // YAML path, e.g. "nodes.mask.inputs.email"
	Details map[string]any `json:"details,omitempty"`
	// Hint is a concrete suggestion for fixing the problem, when one exists.
	Hint  string `json:"hint,omitempty"`
	cause error
}

// New creates an Error with a formatted message.
func New(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Wrap creates an Error that wraps cause (available through errors.Unwrap).
// If cause already is an *Error it is returned unchanged.
func Wrap(code Code, cause error, format string, args ...any) *Error {
	var e *Error
	if errors.As(cause, &e) {
		return e
	}
	msg := fmt.Sprintf(format, args...)
	if cause != nil {
		if msg != "" {
			msg += ": "
		}
		msg += cause.Error()
	}
	return &Error{Code: code, Message: msg, cause: cause}
}

// At returns a copy with file/line/column set.
func (e *Error) At(file string, line, col int) *Error {
	c := *e
	c.File, c.Line, c.Column = file, line, col
	return &c
}

// WithPath returns a copy with the YAML path set.
func (e *Error) WithPath(p string) *Error { c := *e; c.Path = p; return &c }

// WithHint returns a copy with a fix suggestion.
func (e *Error) WithHint(format string, args ...any) *Error {
	c := *e
	c.Hint = fmt.Sprintf(format, args...)
	return &c
}

// WithNode returns a copy with the node set.
func (e *Error) WithNode(n string) *Error { c := *e; c.Node = n; return &c }

// WithPort returns a copy with the port set.
func (e *Error) WithPort(p string) *Error { c := *e; c.Port = p; return &c }

// WithDetail returns a copy with one detail entry added.
func (e *Error) WithDetail(k string, v any) *Error {
	c := *e
	c.Details = map[string]any{}
	for dk, dv := range e.Details {
		c.Details[dk] = dv
	}
	c.Details[k] = v
	return &c
}

// IsWarning reports whether the code is a warning (W_*).
func (e *Error) IsWarning() bool { return strings.HasPrefix(string(e.Code), "W_") }

// Location renders "file:line:col (path)" or "" when unknown.
func (e *Error) Location() string {
	var b strings.Builder
	if e.File != "" {
		b.WriteString(e.File)
		if e.Line > 0 {
			fmt.Fprintf(&b, ":%d", e.Line)
			if e.Column > 0 {
				fmt.Fprintf(&b, ":%d", e.Column)
			}
		}
	}
	if e.Path != "" {
		if b.Len() > 0 {
			b.WriteString(" ")
		}
		b.WriteString("(" + e.Path + ")")
	}
	return b.String()
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString(string(e.Code))
	if loc := e.Location(); loc != "" {
		b.WriteString(" " + loc)
	}
	if e.Node != "" {
		b.WriteString(" node=" + e.Node)
	}
	if e.Port != "" {
		b.WriteString(" port=" + e.Port)
	}
	b.WriteString(": " + e.Message)
	return b.String()
}

func (e *Error) Unwrap() error { return e.cause }

// List is a collection of errors reported together (validation reports all).
type List []*Error

func (l List) Error() string {
	switch len(l) {
	case 0:
		return "no errors"
	case 1:
		return l[0].Error()
	}
	parts := make([]string, len(l))
	for i, e := range l {
		parts[i] = e.Error()
	}
	return strings.Join(parts, "\n")
}

// Err returns nil for an empty list, otherwise the list.
func (l List) Err() error {
	if len(l) == 0 {
		return nil
	}
	return l
}

// Has reports whether any error has the given code.
func (l List) Has(code Code) bool {
	for _, e := range l {
		if e.Code == code {
			return true
		}
	}
	return false
}

// Codes returns the sorted distinct codes in the list.
func (l List) Codes() []Code {
	seen := map[Code]bool{}
	var out []Code
	for _, e := range l {
		if !seen[e.Code] {
			seen[e.Code] = true
			out = append(out, e.Code)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// As extracts the first structured *Error from err (which may be an *Error, a
// List, or wrap either). Any other non-nil error is reported as fallback code.
func As(err error, fallback Code) *Error {
	if err == nil {
		return nil
	}
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	var l List
	if errors.As(err, &l) && len(l) > 0 {
		return l[0]
	}
	return &Error{Code: fallback, Message: err.Error(), cause: err}
}

// CodeOf returns the code of err, or "" if err carries none.
func CodeOf(err error) Code {
	if err == nil {
		return ""
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	var l List
	if errors.As(err, &l) && len(l) > 0 {
		return l[0].Code
	}
	return ""
}

// Flatten converts any error into a List (nil → empty list).
func Flatten(err error, fallback Code) List {
	if err == nil {
		return nil
	}
	var l List
	if errors.As(err, &l) {
		return l
	}
	return List{As(err, fallback)}
}

// Nearest returns the candidate closest to name by edit distance, or "" when
// nothing is reasonably close. It powers "did you mean …?" hints.
func Nearest(name string, candidates []string) string {
	best, bestD := "", len(name)/2+2
	ln := strings.ToLower(name)
	for _, c := range candidates {
		if c == name {
			continue
		}
		d := editDistance(ln, strings.ToLower(c))
		if d < bestD || (d == bestD && best != "" && c < best) {
			best, bestD = c, d
		}
	}
	return best
}

// DidYouMean returns "did you mean `x`?" or "".
func DidYouMean(name string, candidates []string) string {
	if n := Nearest(name, candidates); n != "" {
		return "did you mean `" + n + "`?"
	}
	return ""
}

func editDistance(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	cur := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(rb)]
}
