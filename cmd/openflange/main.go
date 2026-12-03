// Command openflange is the standalone OpenFlange runner: it validates,
// inspects, tests and runs pipes and pipelines without any other product.
//
// Output discipline: data goes to standard output only; diagnostics, progress
// and summaries go to standard error. Exit status: 0 success, 1 a run or test
// failed (or was cancelled), 2 usage or validation error.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"regexp"
	"sort"
	"strings"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/adapter/httppipe"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/registry"
	"github.com/openflange/openflange-go/resolve"
)

// app is the state of one invocation. The engine (standard library,
// adapters) is created lazily so that `version` and `help` start instantly.
type app struct {
	ui  *ui
	eng *openflange.Engine
}

func (a *app) engine() *openflange.Engine {
	if a.eng == nil {
		a.eng = openflange.New()
	}
	return a.eng
}

// resolverOpts configure reference resolution for one command.
type resolverOpts struct {
	target   string // a path used to find the project root ("" = cwd)
	locked   bool
	offline  bool
	registry string
	// credentials are `host[:port]=ENV_NAME` secret references for remote
	// pipe servers (--credential).
	credentials []string
}

// resolver builds the project resolver: local paths, std:, npm:, git: and
// registry references, pinned by openflange.lock.yaml when there is one.
func (a *app) resolver(o resolverOpts) (*resolve.Resolver, error) {
	eng := a.engine()
	target := o.target
	if target == "" || !pathExists(target) {
		target = a.ui.cwd
	}
	root := resolve.FindRoot(target)
	r := &resolve.Resolver{Registry: eng.Registry, Root: root, AllowNetwork: !o.offline && !o.locked, Locked: o.locked,
		Warn: func(msg string) { a.ui.infof("%s %s\n", a.ui.c(cYellow, "warning:"), msg) }}
	loc := registry.Location(o.registry)
	var idx *registry.Index
	var idxErr error
	loaded := false
	r.Index = func(ctx context.Context) (*registry.Index, error) {
		if !loaded {
			idx, idxErr = registry.Load(ctx, loc)
			loaded = true
		}
		return idx, idxErr
	}
	if lp := resolve.FindLock(root); lp != "" {
		lock, err := resolve.LoadLock(lp)
		if err != nil {
			return nil, err
		}
		r.Lock = lock
	} else if o.locked {
		return nil, errs.New(errs.Lock, "--locked needs %s, and there is none in %s or above", resolve.LockFileName, a.ui.rel(root)).
			WithHint("run `openflange resolve` in the project directory to create it")
	}
	r.Offline = o.offline
	creds, err := parseCredentials(o.credentials)
	if err != nil {
		return nil, err
	}
	if creds != nil {
		r.Credentials = creds
		eng.Registry.Register(&httppipe.Adapter{Credentials: creds})
	}
	eng.Resolver = r
	return r, nil
}

var envNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// parseCredentials turns `host[:port]=ENV_NAME` secret references into a
// per-server credential lookup. The token itself is read from the
// environment, never from the command line, and never printed.
func parseCredentials(specs []string) (func(hostport string) (string, bool), error) {
	if len(specs) == 0 {
		return nil, nil
	}
	tokens := map[string]string{}
	for _, spec := range specs {
		host, name, ok := strings.Cut(spec, "=")
		host = strings.ToLower(strings.TrimSpace(host))
		if !ok || host == "" || strings.ContainsAny(host, "/@ ") {
			return nil, &usageErr{"--credential expects host[:port]=ENV_NAME, e.g. --credential pipes.example.com=PIPES_TOKEN"}
		}
		if !envNameRe.MatchString(name) {
			// do not echo it: it may be a token pasted by mistake
			return nil, &usageErr{"--credential " + host + "=…: the part after = must be the NAME of an environment variable that holds the token, not the token itself"}
		}
		v, set := os.LookupEnv(name)
		if !set || v == "" {
			return nil, errs.New(errs.Param, "--credential %s=%s: the environment variable %s is not set", host, name, name).
				WithHint("export %s with the bearer token of %s before running", name, host)
		}
		tokens[host] = v
	}
	return func(hostport string) (string, bool) {
		hostport = strings.ToLower(hostport)
		if t, ok := tokens[hostport]; ok {
			return t, true
		}
		if h, _, err := net.SplitHostPort(hostport); err == nil {
			if t, ok := tokens[h]; ok {
				return t, true
			}
		}
		return "", false
	}, nil
}

func pathExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

var commands []*command

func init() {
	commands = []*command{cmdRun, cmdValidate, cmdInspect, cmdTest, cmdInit, cmdSearch, cmdResolve, cmdUpdate, cmdServe, cmdVersion, cmdCompletion, cmdHelp}
}

func findCommand(name string) *command {
	for _, c := range commands {
		if c.name == name {
			return c
		}
	}
	return nil
}

func commandNames() []string {
	var out []string
	for _, c := range commands {
		out = append(out, c.name)
	}
	sort.Strings(out)
	return out
}

func main() { os.Exit(run(os.Args[1:])) }

func run(args []string) int {
	// global flags may precede the command
	noColor := false
	jsonOut := false
	for len(args) > 0 && strings.HasPrefix(args[0], "-") {
		switch args[0] {
		case "-h", "--help", "-help":
			args = append([]string{"help"}, args[1:]...)
		case "--version", "-V":
			args = append([]string{"version"}, args[1:]...)
		case "--no-color":
			noColor = true
			args = args[1:]
		case "--json":
			jsonOut = true
			args = args[1:]
		default:
			u := newUI(noColor)
			msg := fmt.Sprintf("unknown flag %s before the command", args[0])
			return u.usageError("", "%s", msg)
		}
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			break
		}
	}
	for _, a := range args {
		if a == "--no-color" || a == "--no-color=true" {
			noColor = true
		}
	}
	a := &app{ui: newUI(noColor)}
	if len(args) == 0 {
		printOverview(a.ui, a.ui.err)
		return 2
	}
	cmd := findCommand(args[0])
	if cmd == nil {
		msg := fmt.Sprintf("unknown command %q", args[0])
		if n := errs.Nearest(args[0], commandNames()); n != "" {
			msg += fmt.Sprintf(" — did you mean `openflange %s`?", n)
		}
		return a.ui.usageError("", "%s", msg)
	}
	p, err := cmd.parseArgs(args[1:])
	if err != nil {
		return a.ui.usageError(cmd.name, "%s", err.Error())
	}
	if p.bools["help"] {
		printCommandHelp(a.ui, a.ui.out, cmd)
		return 0
	}
	a.ui.jsonOut = p.bools["json"] || jsonOut
	a.ui.quiet = p.bools["quiet"]
	a.ui.verbose = p.bools["verbose"]
	return cmd.run(a, p)
}

// fail reports err and returns the exit code: 2 for usage errors and
// anything found before execution.
func (a *app) fail(cmd string, err error) int {
	if ue, ok := err.(*usageErr); ok {
		return a.ui.usageError(cmd, "%s", ue.msg)
	}
	a.ui.reportErrors(err)
	return 2
}

var cmdHelp = &command{
	name: "help", summary: "Show help for a command", usage: "openflange help [command]",
	run: func(a *app, p *parsed) int {
		if len(p.pos) == 0 {
			printOverview(a.ui, a.ui.out)
			return 0
		}
		c := findCommand(p.pos[0])
		if c == nil {
			msg := fmt.Sprintf("unknown command %q", p.pos[0])
			if n := errs.Nearest(p.pos[0], commandNames()); n != "" {
				msg += fmt.Sprintf(" — did you mean `openflange help %s`?", n)
			}
			return a.ui.usageError("", "%s", msg)
		}
		printCommandHelp(a.ui, a.ui.out, c)
		return 0
	},
}
