package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/httpserver"
)

// ServeTokenEnv is the environment variable holding the bearer token of
// `openflange serve`.
const ServeTokenEnv = "OPENFLANGE_SERVE_TOKEN"

var cmdServe = &command{
	name: "serve", summary: "Serve pipes over the HTTP Pipe Protocol",
	usage: "openflange serve <pipe|pipeline|dir> [--addr 127.0.0.1:8080] [flags]",
	long: `Serves the target with the HTTP Pipe Protocol (https://openflange.org/http/v0.1):
discovery, sessions and one streaming request per port. The target is a pipe
directory, a pipeline.yaml, a reference such as std:filter, or a directory
tree, in which case every pipe found in it is served.

Authentication. Set the bearer token in the OPENFLANGE_SERVE_TOKEN environment
variable (preferred: command-line arguments are visible to other local users)
or pass --token. Without a token the server only binds to a loopback address;
--insecure-no-auth lifts that, and anyone who can reach the port can then run
the served pipes. Every session additionally gets its own short-lived token.

TLS. The server speaks plain HTTP. For anything but loopback, put it behind a
TLS-terminating reverse proxy that does not buffer requests or responses, and
pass its address with --public-url.

Permissions. Served pipes run with exactly the grants given here (--grant,
--trusted). Clients choose parameters and ports, never permissions.

The startup summary goes to standard error (with --json: one JSON document on
standard output). --verbose adds one structured access-log line per request;
credentials never appear in it. SIGINT or SIGTERM cancels the open sessions
and exits.`,
	flags: append(append([]flagDef{
		{name: "addr", arg: "host:port", def: "127.0.0.1:8080", help: "listen address (port 0 picks a free port)"},
		{name: "token", arg: "token", help: "bearer token (prefer the OPENFLANGE_SERVE_TOKEN environment variable)"},
		{name: "insecure-no-auth", help: "allow a non-loopback address without a token"},
		{name: "base-path", arg: "/prefix", help: "URL prefix of the protocol, e.g. /v1"},
		{name: "public-url", arg: "url", help: "externally visible base URL when behind a proxy"},
		{name: "max-sessions", arg: "n", def: "64", help: "concurrently open sessions; beyond it session creation answers 429"},
		{name: "session-ttl", arg: "duration", def: "60s", help: "how long a session may wait for its attachments"},
		{name: "max-duration", arg: "duration", def: "none", help: "longest running time of one session"},
	}, grantFlags...), resolveFlags...),
	examples: []string{
		"openflange serve ./examples/email/pipes/lowercase",
		"OPENFLANGE_SERVE_TOKEN=$(openssl rand -hex 24) openflange serve ./examples/email --addr 0.0.0.0:8080",
		"openflange serve ./pipes/summary --grant subprocess --verbose",
	},
	run: runServe,
}

type serveJSON struct {
	Spec    string                `json:"spec"`
	Address string                `json:"address"`
	URL     string                `json:"url"`
	Auth    string                `json:"auth"`
	Pipes   []httpserver.PipeInfo `json:"pipes"`
}

func runServe(a *app, p *parsed) int {
	u := a.ui
	if len(p.pos) != 1 {
		return u.usageError("serve", "serve needs exactly one target (a pipe directory, pipeline.yaml, reference or directory tree), got %d", len(p.pos))
	}
	target := p.pos[0]
	addr := p.str("addr")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return u.usageError("serve", "--addr %s: expected host:port, e.g. 127.0.0.1:8080", addr)
	}
	grants, err := parseGrants(p)
	if err != nil {
		return a.fail("serve", err)
	}
	cfg := httpserver.Config{Grants: grants, Trusted: p.bools["trusted"], BasePath: p.str("base-path"), PublicURL: strings.TrimRight(p.str("public-url"), "/"),
		EvalExpr: openflange.EvalExpr}
	if v := p.str("max-sessions"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return u.usageError("serve", "--max-sessions %s: expected a positive integer", v)
		}
		cfg.MaxSessions = n
	}
	for flag, dst := range map[string]*time.Duration{"session-ttl": &cfg.IdleTTL, "max-duration": &cfg.MaxDuration} {
		if v := p.str(flag); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				return u.usageError("serve", "--%s %s: expected a duration such as 30s or 5m", flag, v)
			}
			*dst = d
		}
	}

	// the token: environment first, then --token; its value is never printed
	token, source := os.Getenv(ServeTokenEnv), "bearer token from "+ServeTokenEnv
	if p.has("token") {
		if token != "" {
			u.infof("%s both %s and --token are set; using --token\n", u.c(cBold+cYellow, "warning:"), ServeTokenEnv)
		}
		token, source = p.str("token"), "bearer token from --token"
		if token == "" {
			return u.usageError("serve", "--token must not be empty")
		}
		u.infof("%s --token is visible to other local users in the process list; prefer %s\n", u.c(cBold+cYellow, "warning:"), ServeTokenEnv)
	}
	loopback := httpserver.IsLoopbackAddr(addr)
	if token == "" {
		source = "none (loopback only)"
		if !loopback {
			if !p.bools["insecure-no-auth"] {
				a.ui.reportErrors(errs.New(errs.Permission, "refusing to serve on %s without authentication: the address is reachable from other machines", addr).
					WithHint("set a token in the %s environment variable, bind to 127.0.0.1, or pass --insecure-no-auth to accept that anyone who can reach the port can run the served pipes", ServeTokenEnv))
				return 2
			}
			source = "NONE (--insecure-no-auth)"
		}
	}
	cfg.Token = token
	if cfg.Trusted {
		a.trustedNotice()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if _, err := a.resolver(resolverOpts{target: target, locked: p.bools["locked"], offline: p.bools["offline"], registry: p.str("registry"), credentials: p.vals["credential"]}); err != nil {
		return a.fail("serve", err)
	}
	eng := a.engine()
	cfg.Registry, cfg.Resolver = eng.Registry, eng.Resolver
	if u.verbose {
		var mu sync.Mutex
		cfg.Log = func(e httpserver.Access) {
			mu.Lock()
			defer mu.Unlock()
			if u.jsonOut {
				line, _ := json.Marshal(e)
				fmt.Fprintf(u.err, "%s\n", line)
				return
			}
			aborted := ""
			if e.Aborted {
				aborted = " aborted"
			}
			fmt.Fprintf(u.err, "%s %s %s %d %dB %dms %s%s\n", e.Time.UTC().Format("2006-01-02T15:04:05.000Z"), e.Method, e.Path, e.Status, e.Bytes, e.Millis, e.Remote, aborted)
		}
	}
	srv := httpserver.New(cfg)
	defer srv.Close()

	// a pipe, a pipeline or a reference is served alone; any other directory
	// is searched for pipes
	if st, serr := os.Stat(target); serr == nil && st.IsDir() && !pathExists(target+"/OPENFLANGE.md") && !pathExists(target+"/pipeline.yaml") {
		if _, err := srv.AddDir(ctx, target); err != nil {
			return a.fail("serve", err)
		}
	} else if _, err := srv.Add(ctx, target); err != nil {
		return a.fail("serve", err)
	}
	pipes := srv.Pipes()
	if len(pipes) == 0 {
		a.ui.reportErrors(errs.New(errs.Ref, "no pipe found in %s", u.rel(target)).WithHint("a pipe is a directory with an OPENFLANGE.md; `openflange init` creates one"))
		return 2
	}

	l, err := net.Listen("tcp", addr)
	if err != nil {
		a.ui.reportErrors(errs.New(errs.Resource, "cannot listen on %s: %v", addr, err).WithHint("choose another address with --addr, or port 0 for any free port"))
		return 2
	}
	bound := l.Addr().String()
	base := cfg.PublicURL
	if base == "" {
		base = "http://" + bound + strings.TrimRight(cfg.BasePath, "/")
	}
	if u.jsonOut {
		u.printJSON(u.out, serveJSON{Spec: httpserver.Spec, Address: bound, URL: base, Auth: source, Pipes: pipes})
	} else if !u.quiet {
		serveCard(u, bound, base, source, token != "", loopback, pipes)
	}
	if err := srv.Serve(ctx, l); err != nil {
		a.ui.reportErrors(errs.New(errs.Runtime, "the server stopped: %v", err))
		return 1
	}
	u.infof("\n%s stopped; open sessions were cancelled\n", u.sym("■", "serve:"))
	return 0
}

func serveCard(u *ui, bound, base, auth string, hasToken, loopback bool, pipes []httpserver.PipeInfo) {
	w := u.err
	fmt.Fprintf(w, "%s  %s\n", u.c(cBold, "OpenFlange HTTP Pipe Protocol server"), u.c(cDim, httpserver.Spec))
	fmt.Fprintf(w, "  listening  %s\n", u.c(cBold+cCyan, base))
	fmt.Fprintf(w, "  auth       %s\n", auth)
	if !loopback {
		fmt.Fprintf(w, "  %s this server speaks plain HTTP: terminate TLS in a reverse proxy that does not buffer, and pass --public-url\n", u.c(cBold+cYellow, "warning:"))
	}
	if !hasToken && !loopback {
		fmt.Fprintf(w, "  %s no authentication: anyone who can reach %s can run these pipes\n", u.c(cBold+cYellow, "warning:"), bound)
	}
	fmt.Fprintf(w, "\n  %s\n", u.c(cBold, "PIPES"))
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	for _, p := range pipes {
		fmt.Fprintf(tw, "    %s\t%s\tin: %s\tout: %s\n", p.ID, p.Version, orDash(strings.Join(p.Inputs, ", ")), orDash(strings.Join(p.Outputs, ", ")))
	}
	tw.Flush()
	first := pipes[0]
	hdr := ""
	if hasToken {
		hdr = ` -H "Authorization: Bearer $` + ServeTokenEnv + `"`
	}
	fmt.Fprintf(w, "\n  %s\n", u.c(cBold, "TRY IT"))
	fmt.Fprintf(w, "    curl -s%s %s/pipes\n", hdr, base)
	fmt.Fprintf(w, "    curl -s%s %s/pipes/%s\n", hdr, base, first.ID)
	fmt.Fprintf(w, "    curl -s%s -X POST -H 'Content-Type: application/json' \\\n         -d '{\"version\":\"%s\",\"inputs\":%s,\"outputs\":%s,\"parameters\":{}}' %s/pipes/%s/sessions\n",
		hdr, first.Version, jsonList(first.Inputs), jsonList(first.Outputs), base, first.ID)
	fmt.Fprintf(w, "    then, concurrently and with the session token: POST …/sessions/<id>/inputs/<name> (Content-Type: application/x-ndjson)\n")
	fmt.Fprintf(w, "    and GET …/sessions/<id>/outputs/<name>; GET …/sessions/<id> is the authoritative result. See docs/cli.md.\n")
	fmt.Fprintf(w, "\n  Press Ctrl-C to stop.\n")
}

func orDash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}

func jsonList(l []string) string {
	if l == nil {
		l = []string{}
	}
	b, _ := json.Marshal(l)
	return string(b)
}
