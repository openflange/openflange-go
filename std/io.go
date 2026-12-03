package std

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safehttp"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// Stdin and Stdout are the streams used by std:stdin and std:stdout. They
// default to the process streams and can be replaced by embedding
// applications and tests (not concurrently with a run).
var (
	Stdin  io.Reader = os.Stdin
	Stdout io.Writer = os.Stdout
)

func init() {
	register("stdin", &pipe{run: runStdin})
	register("stdout", &pipe{run: runStdout})
	register("discard", &pipe{run: runDiscard})
	register("file-source", &pipe{check: checkFileSource, run: runFileSource})
	register("file-sink", &pipe{check: checkFileSink, run: runFileSink})
	register("http-source", &pipe{check: checkHTTPSource, run: runHTTPSource})
}

// std:stdin — source: NDJSON from the runner's standard input.
func runStdin(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	_, err := stream.Copy(ctx, nio.Out("out"), stream.NewNDJSONReader(Stdin))
	return err
}

// std:stdout — sink: NDJSON to the runner's standard output.
func runStdout(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	_, err := stream.Copy(ctx, stream.NewNDJSONWriter(Stdout), nio.In("in"))
	if err != nil && ctx.Err() == nil && errs.CodeOf(err) == "" {
		return errs.New(errs.Runtime, "writing to standard output failed: %v", err)
	}
	return err
}

// std:discard — sink: consumes and drops everything.
func runDiscard(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	return eachBatch(ctx, nio.In("in"), func(stream.Batch) error { return nil })
}

func pathParam(n *adapter.Node) (string, error) {
	p := n.Params.String("path")
	if p == "" {
		return "", errs.New(errs.Param, "parameter \"path\" must be a non-empty file path")
	}
	// std 5.7: a relative path resolves against the directory of the
	// pipeline file containing the node (the working directory for a pipe
	// run directly).
	if !filepath.IsAbs(p) && n.BaseDir != "" {
		p = filepath.Join(n.BaseDir, p)
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", errs.New(errs.Param, "parameter \"path\" cannot be resolved")
	}
	return abs, nil
}

func checkFileSource(ctx context.Context, n *adapter.Node) error {
	abs, err := pathParam(n)
	if err != nil {
		return err
	}
	if !manifest.PathAllowed(n.Grants.Filesystem.Read, abs) {
		return errs.New(errs.Permission, "std:file-source may not read %s: the path is not covered by a filesystem.read grant", abs).
			WithHint("grant it with `--grant filesystem.read=%s` (or `grants: {filesystem: {read: [...]}}` on the node)", filepath.Dir(abs))
	}
	return nil
}

// std:file-source — source: NDJSON records from a local file. The path must
// be covered by the node's filesystem.read grant (enforced here).
func runFileSource(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	if err := checkFileSource(ctx, n); err != nil {
		return err
	}
	abs, _ := pathParam(n)
	f, err := os.Open(abs)
	if err != nil {
		return errs.New(errs.Runtime, "cannot open %s: %s", abs, osMsg(err))
	}
	defer f.Close()
	if st, err := f.Stat(); err == nil && st.IsDir() {
		return errs.New(errs.Runtime, "%s is a directory", abs)
	}
	_, err = stream.Copy(ctx, nio.Out("out"), stream.NewNDJSONReader(f))
	return err
}

func osMsg(err error) string {
	if pe, ok := err.(*os.PathError); ok {
		return pe.Err.Error()
	}
	return err.Error()
}

func checkFileSink(ctx context.Context, n *adapter.Node) error {
	abs, err := pathParam(n)
	if err != nil {
		return err
	}
	if !manifest.PathAllowed(n.Grants.Filesystem.Write, abs) {
		return errs.New(errs.Permission, "std:file-sink may not write %s: the path is not covered by a filesystem.write grant", abs).
			WithHint("grant it with `--grant filesystem.write=%s` (or `grants: {filesystem: {write: [...]}}` on the node)", filepath.Dir(abs))
	}
	return nil
}

// std:file-sink — sink: NDJSON records to a local file (truncate or append).
// Nothing is rolled back: on failure the file keeps what was written.
func runFileSink(ctx context.Context, n *adapter.Node, nio *adapter.IO) (err error) {
	if err := checkFileSink(ctx, n); err != nil {
		return err
	}
	abs, _ := pathParam(n)
	if st, serr := os.Stat(abs); serr == nil && st.IsDir() {
		return errs.New(errs.Runtime, "%s is a directory", abs)
	}
	flags := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	if n.Params.Bool("append", false) {
		flags = os.O_WRONLY | os.O_CREATE | os.O_APPEND
	}
	f, oerr := os.OpenFile(abs, flags, 0o644)
	if oerr != nil {
		return errs.New(errs.Runtime, "cannot open %s for writing: %s", abs, osMsg(oerr))
	}
	bw := bufio.NewWriterSize(f, 256<<10)
	defer func() {
		ferr := bw.Flush()
		cerr := f.Close()
		if err == nil && (ferr != nil || cerr != nil) {
			err = errs.New(errs.Runtime, "writing %s failed", abs)
		}
	}()
	in := nio.In("in")
	return eachBatch(ctx, in, func(b stream.Batch) error {
		for _, it := range b.All() {
			if _, werr := bw.Write(it.Bytes()); werr != nil {
				return errs.New(errs.Runtime, "writing %s failed: %s", abs, osMsg(werr))
			}
			if werr := bw.WriteByte('\n'); werr != nil {
				return errs.New(errs.Runtime, "writing %s failed: %s", abs, osMsg(werr))
			}
		}
		return nil
	})
}

// DefaultHTTPTimeoutMs is the default of std:http-source's `timeoutMs`.
const DefaultHTTPTimeoutMs = 30000

func checkHTTPSource(ctx context.Context, n *adapter.Node) error {
	raw := n.Params.String("url")
	if raw == "" {
		return errs.New(errs.Param, "parameter \"url\" must be a non-empty URL")
	}
	u, err := safehttp.CheckURL(raw)
	if err != nil {
		return err
	}
	if t := n.Params.Int("timeoutMs", DefaultHTTPTimeoutMs); t < 1 || t > 24*3600*1000 {
		return errs.New(errs.Param, "parameter \"timeoutMs\" must be between 1 and 86400000")
	}
	if hp := safehttp.HostPort(u); !manifest.HostAllowed(n.Grants.Network, hp) {
		return errs.New(errs.Permission, "std:http-source may not contact %s: the destination is not covered by a network grant", hp).
			WithHint("grant it with `--grant network=%s` (or `grants: {network: [%s]}` on the node)", hp, hp)
	}
	return nil
}

// std:http-source — source: NDJSON records streamed from one HTTP(S) GET.
// SSRF-safe: HTTPS only (plain HTTP for loopback), every contacted host must
// be covered by the node's network grant, no redirects to other classes of
// address. `timeoutMs` bounds the whole exchange including the body.
func runHTTPSource(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	if err := checkHTTPSource(ctx, n); err != nil {
		return err
	}
	timeout := time.Duration(n.Params.Int("timeoutMs", DefaultHTTPTimeoutMs)) * time.Millisecond
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	timedOut := func() bool { return ctx.Err() == nil && rctx.Err() == context.DeadlineExceeded }
	tooSlow := func() error {
		return errs.New(errs.Timeout, "std:http-source did not finish within timeoutMs=%d", timeout.Milliseconds()).
			WithHint("raise `timeoutMs`; it bounds the whole request including the response body")
	}
	client := safehttp.New(safehttp.Options{Timeout: -1, AllowHost: func(hp string) bool {
		return manifest.HostAllowed(n.Grants.Network, hp)
	}})
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, n.Params.String("url"), nil)
	if err != nil {
		return errs.New(errs.Param, "parameter \"url\" is not a valid URL")
	}
	req.Header.Set("Accept", stream.MediaNDJSON+", "+stream.MediaJSONL)
	req.Header.Set("User-Agent", "openflange-go")
	resp, err := client.Do(req)
	if err != nil {
		if timedOut() {
			return tooSlow()
		}
		return err
	}
	// closing the body when the context ends unblocks a pending read
	stop := context.AfterFunc(rctx, func() { resp.Body.Close() })
	defer stop()
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errs.New(errs.Runtime, "GET %s returned HTTP %d (expected 200)", req.URL.Host, resp.StatusCode)
	}
	_, err = stream.Copy(ctx, nio.Out("out"), stream.NewNDJSONReader(resp.Body))
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if timedOut() {
			return tooSlow()
		}
	}
	return err
}
