// Package starlark implements the Starlark language binding of OpenFlange:
// `expression` and `script` implementations, the `$expr` parameter binding,
// and the expression engine used by the standard library (std:map,
// std:filter, ...).
//
// Programs run sandboxed: no `load`, no file or network access, no ambient
// environment, and a per-call execution step limit. Starlark has no memory
// limit; a hostile script can still allocate heavily (documented limitation).
package starlark

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/openflange/openflange-go/errs"
	sljson "go.starlark.net/lib/json"
	slmath "go.starlark.net/lib/math"
	sl "go.starlark.net/starlark"
	"go.starlark.net/syntax"
)

// DefaultMaxSteps is the default Starlark execution step limit per call (one
// item, or one $expr evaluation).
const DefaultMaxSteps = 50_000_000

var fileOptions = &syntax.FileOptions{Set: true, GlobalReassign: true, TopLevelControl: true}

var keywords = map[string]bool{"and": true, "break": true, "continue": true, "def": true, "elif": true, "else": true,
	"for": true, "if": true, "in": true, "lambda": true, "load": true, "not": true, "or": true, "pass": true,
	"return": true, "while": true, "as": true, "assert": true, "async": true, "await": true, "class": true, "del": true,
	"except": true, "finally": true, "from": true, "global": true, "import": true, "is": true, "nonlocal": true,
	"raise": true, "try": true, "with": true, "yield": true}

// IsKeyword reports whether name cannot be used as a Starlark variable.
func IsKeyword(name string) bool { return keywords[name] }

func baseEnv() sl.StringDict {
	return sl.StringDict{"json": sljson.Module, "math": slmath.Module}
}

// Program is a compiled Starlark function: immutable and shareable between
// goroutines. Create per-goroutine Runners to call it.
type Program struct {
	prog   *sl.Program
	entry  string
	nargs  int
	source string
	extra  []string // names of host builtins the program may reference
	keys   []string // members of the first argument an expression needs (nil = all)
}

// CompileExpr compiles a single Starlark expression into a function of the
// named arguments, e.g. CompileExpr("item.upper()", "item", "params").
func CompileExpr(expr string, args ...string) (*Program, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, errs.New(errs.Param, "empty Starlark expression")
	}
	parsed, err := fileOptions.ParseExpr("expr", expr, 0)
	if err != nil {
		return nil, errs.New(errs.Param, "invalid Starlark expression %q: %s", expr, syntaxMsg(err))
	}
	for _, a := range args {
		if IsKeyword(a) {
			return nil, errs.New(errs.Manifest, "%q is a Starlark keyword and cannot be used as a variable name", a)
		}
	}
	src := "def __expr__(" + strings.Join(args, ", ") + "):\n    return (\n" + expr + "\n)\n"
	p, err := compile("expr", src, "__expr__", len(args), nil, func(msg string) string {
		return fmt.Sprintf("invalid Starlark expression %q: %s", expr, msg)
	})
	if err == nil && len(args) > 0 {
		p.keys, _ = projectedKeys(parsed, args[0])
	}
	return p, err
}

// CompileScript compiles a Starlark module that must define the function
// `entry` taking nargs positional arguments. hostBuiltins names host-provided
// functions (such as "emit") that the script may call.
func CompileScript(filename string, src []byte, entry string, nargs int, hostBuiltins ...string) (*Program, error) {
	return compile(filename, string(src), entry, nargs, hostBuiltins, func(msg string) string { return msg })
}

func compile(filename, src, entry string, nargs int, extra []string, wrap func(string) string) (*Program, error) {
	isPredeclared := func(name string) bool {
		if _, ok := baseEnv()[name]; ok {
			return true
		}
		for _, e := range extra {
			if e == name {
				return true
			}
		}
		return false
	}
	_, prog, err := sl.SourceProgramOptions(fileOptions, filename, src, isPredeclared)
	if err != nil {
		return nil, errs.New(errs.Param, "%s", wrap(syntaxMsg(err)))
	}
	return &Program{prog: prog, entry: entry, nargs: nargs, source: filename, extra: extra}, nil
}

func syntaxMsg(err error) string {
	var se syntax.Error
	if errors.As(err, &se) {
		return fmt.Sprintf("%s (line %d, column %d)", se.Msg, se.Pos.Line, se.Pos.Col)
	}
	return err.Error()
}

// Runner is one instantiation of a Program bound to a thread. It is NOT safe
// for concurrent use; create one per goroutine.
type Runner struct {
	thread   *sl.Thread
	fn       sl.Callable
	maxSteps uint64
	stop     func() bool
	keys     []string // projection of the first argument (see project.go)
	scratch  *sl.Dict // reused projected item
}

// RunnerOptions configures NewRunner.
type RunnerOptions struct {
	// Print receives output of print() (diagnostics). May be nil.
	Print func(msg string)
	// MaxSteps limits execution steps per call (default DefaultMaxSteps).
	MaxSteps uint64
	// Builtins provides the host functions named at compile time.
	Builtins map[string]*sl.Builtin
}

// NewRunner initialises the program's globals and returns a Runner whose
// calls are cancelled when ctx is done. Call Close when finished.
func (p *Program) NewRunner(ctx context.Context, o RunnerOptions) (*Runner, error) {
	th := &sl.Thread{Name: p.source}
	th.Print = func(_ *sl.Thread, msg string) {
		if o.Print != nil {
			o.Print(msg)
		}
	}
	r := &Runner{thread: th, maxSteps: o.MaxSteps, keys: p.keys}
	if r.maxSteps == 0 {
		r.maxSteps = DefaultMaxSteps
	}
	r.stop = context.AfterFunc(ctx, func() { th.Cancel("cancelled") })
	env := baseEnv()
	for _, name := range p.extra {
		b, ok := o.Builtins[name]
		if !ok {
			r.Close()
			return nil, errs.New(errs.Runtime, "host builtin %q was not provided", name)
		}
		env[name] = b
	}
	th.SetMaxExecutionSteps(r.maxSteps)
	globals, err := p.prog.Init(th, env)
	if err != nil {
		r.Close()
		return nil, convertErr(err)
	}
	globals.Freeze()
	fnv, ok := globals[p.entry]
	if !ok {
		r.Close()
		return nil, errs.New(errs.Manifest, "%s does not define the entrypoint function `%s`", p.source, p.entry).
			WithHint("define `def %s(item, params):` or set `implementation.entrypoint`", p.entry)
	}
	fn, ok := fnv.(*sl.Function)
	if !ok {
		r.Close()
		return nil, errs.New(errs.Manifest, "`%s` in %s is a %s, not a function", p.entry, p.source, fnv.Type())
	}
	if fn.NumParams() != p.nargs && !(fn.HasVarargs() && fn.NumParams()-1 <= p.nargs) {
		r.Close()
		return nil, errs.New(errs.Manifest, "`%s` in %s must take %d positional parameters, it takes %d", p.entry, p.source, p.nargs, fn.NumParams())
	}
	r.fn = fn
	return r, nil
}

// Close releases the runner's cancellation hook.
func (r *Runner) Close() {
	if r.stop != nil {
		r.stop()
	}
}

// Call invokes the program with positional arguments.
func (r *Runner) Call(args ...sl.Value) (sl.Value, error) {
	r.thread.SetMaxExecutionSteps(r.thread.ExecutionSteps() + r.maxSteps)
	v, err := sl.Call(r.thread, r.fn, args, nil)
	if err != nil {
		return nil, convertErr(err)
	}
	return v, nil
}

var codedFail = regexp.MustCompile(`^fail: (E_PARAM|E_FORMAT|E_RESOURCE|E_RUNTIME): ?`)

// convertErr turns a Starlark evaluation error into a structured error. A
// script can choose the code by calling fail("E_PARAM: message") (also
// E_FORMAT, E_RESOURCE); everything else is E_RUNTIME.
func convertErr(err error) error {
	var ee *sl.EvalError
	if errors.As(err, &ee) {
		msg := ee.Msg
		code := errs.Runtime
		if m := codedFail.FindStringSubmatch(msg); m != nil {
			code = errs.Code(m[1])
			msg = strings.TrimPrefix(msg, m[0])
		} else {
			msg = strings.TrimPrefix(msg, "fail: ")
		}
		switch {
		case strings.Contains(msg, "Starlark computation cancelled: cancelled"):
			return context.Canceled
		case strings.Contains(msg, "too many steps"):
			code, msg = errs.Resource, "Starlark execution step limit exceeded"
		}
		e := errs.New(code, "%s", msg)
		var host *errs.Error
		if errors.As(ee.Unwrap(), &host) {
			e = host // raised by a host builtin (emit): keep its code, port and hint
		}
		for i := len(ee.CallStack) - 1; i >= 0; i-- {
			fr := ee.CallStack[i]
			if fr.Pos.Line > 0 && fr.Name != "__expr__" {
				e = e.WithDetail("at", fmt.Sprintf("%s:%d:%d in %s", fr.Pos.Filename(), fr.Pos.Line, fr.Pos.Col, fr.Name))
				break
			}
		}
		return e
	}
	return errs.Wrap(errs.Runtime, err, "")
}

// EvalExpr compiles and evaluates one expression with the given variables
// (Go parameter values) and returns the result as a Go parameter value. It is
// the implementation of the `$expr` parameter binding.
func EvalExpr(ctx context.Context, expr string, vars map[string]any) (any, error) {
	names := make([]string, 0, len(vars))
	for k := range vars {
		names = append(names, k)
	}
	sortStrings(names)
	p, err := CompileExpr(expr, names...)
	if err != nil {
		return nil, err
	}
	r, err := p.NewRunner(ctx, RunnerOptions{MaxSteps: 1_000_000})
	if err != nil {
		return nil, err
	}
	defer r.Close()
	args := make([]sl.Value, len(names))
	for i, n := range names {
		v, err := GoValue(vars[n])
		if err != nil {
			return nil, errs.New(errs.Param, "%v", err)
		}
		v.Freeze()
		args[i] = v
	}
	out, err := r.Call(args...)
	if err != nil {
		return nil, err
	}
	g, err := ToGo(out)
	if err != nil {
		return nil, errs.New(errs.Param, "expression result: %v", err)
	}
	return g, nil
}
