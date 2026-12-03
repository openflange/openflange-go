package exec

// Batch mode for subprocess pipes (cli/v0.1 sections 5.1 and 5.2).
//
// The runner (stream.Slicer) forms the slices; this file frames them for the
// process. One slice is in flight at a time: the next request is written
// only when the previous one was answered, while the Slicer keeps
// accumulating the next slice in the background.
//
//	delivery lines (5.1)   stdin : one JSON array per slice
//	                       stdout: one JSON array of output items per input line
//	delivery file  (5.2)   every slice is an NDJSON file in a private directory
//	  long-running process stdin : {"input": path, "output": path, "items": n}
//	                       stdout: {"ok": true} once the output file is written
//	  per-batch invocation the command is started once per slice with
//	                       {batch.input} / {batch.output} substituted
//
// exec.go chooses this transport instead of the plain codecs when the node is
// in batch mode; everything about process management stays there.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// DefaultMaxBatchFileBytes bounds one batch output file.
const DefaultMaxBatchFileBytes = 1 << 30

// BatchConfig is the `batch` member of the config document.
type BatchConfig struct {
	MaxItems  int    `json:"maxItems"`
	MaxWaitMs int    `json:"maxWaitMs"`
	Delivery  string `json:"delivery"`
	Dir       string `json:"dir,omitempty"` // file delivery: the directory of the batch files
}

// SupportsBatch implements adapter.BatchAdapter: executables, and scripts run
// by an interpreter, receive slices in the framing of the CLI specification.
func (a *Adapter) SupportsBatch(impl *manifest.Implementation) bool { return a.Supports(impl) }

// batchCheck validates the batch-mode shape of a node and records how its
// slices are delivered.
func batchCheck(n *adapter.Node, p *prepared, rawCommand []string) error {
	if n.Batch == nil {
		return nil
	}
	m := n.Manifest
	in := m.InputOrder[0]
	if p.stdin != in {
		return errs.New(errs.Manifest, "pipe %q is in batch mode, so its input %q must be the one on standard input", m.ID, in)
	}
	if out := p.stdout; out != "" && !m.Outputs[out].Kind.JSONLines() {
		return errs.New(errs.Manifest, "pipe %q is in batch mode: the output on standard output (%q) must be of kind records, values or windows, not %s", m.ID, out, m.Outputs[out].Kind).
			WithHint("in batch mode standard output carries one JSON array per batch; bind a text or binary output to an additional port")
	}
	if mt := orDefault(n.Inputs[in].MediaType, m.Inputs[in].Media()[0]); !isNDJSON(mt) {
		return errs.New(errs.Unsupported, "pipe %q is in batch mode: its input must be application/x-ndjson, not %s", m.ID, mt)
	}
	if out := p.stdout; out != "" && n.Outputs[out].Enabled {
		if mt := orDefault(n.Outputs[out].MediaType, m.Outputs[out].Media()[0]); !isNDJSON(mt) {
			return errs.New(errs.Unsupported, "pipe %q is in batch mode: its output %q must be application/x-ndjson, not %s", m.ID, out, mt)
		}
	}
	if n.Batch.File() {
		if err := checkBatchTmp(); err != nil {
			return err
		}
	}
	if n.Batch.File() && m.Implementation.Type == manifest.ImplExecutable {
		p.perBatch, p.perBatchOut, _ = manifest.BatchPlaceholders(rawCommand)
		if p.perBatch && len(p.extraOut) > 0 {
			return errs.New(errs.Unsupported, "pipe %q is started once per batch; additional output ports (%s) are not supported in that mode", m.ID, strings.Join(p.extraOut, ", ")).
				WithHint("leave them unconnected, or use a long-running process (a command without {batch.input})")
		}
	}
	return nil
}

func isNDJSON(mediaType string) bool {
	mt, err := stream.NormalizeMediaType(mediaType)
	return err == nil && strings.HasPrefix(mt, stream.MediaNDJSON)
}

// ---- batch files -----------------------------------------------------------

// batchFiles owns the directory of a node's batch files. The input file of
// the accumulating slice is written while the previous slice is processed;
// at most three files exist: input and output of the slice in flight and the
// input of the accumulating one.
type batchFiles struct {
	dir   string
	limit int64
	mu    sync.Mutex
	open  map[int]*spoolFile
	err   error
}

type spoolFile struct {
	f *os.File
	w *bufio.Writer
}

// safeDirChars: the directory is substituted into command arguments (SQL,
// scripts), so it must not need quoting.
func safePath(p string) bool {
	for _, c := range p {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '/', c == '.', c == '_', c == '-', c == '+', c == ':', c == '\\':
		default:
			return false
		}
	}
	return p != ""
}

// checkBatchTmp verifies, before anything runs, that batch files can be kept
// in the system's temporary directory (cli/v0.1 section 5.2, rule 3): the
// directory must exist, be writable, and have an absolute path that needs no
// quoting, because the path of a batch file is substituted into command
// arguments (`{batch.input}` inside an SQL string, for example).
func checkBatchTmp() error {
	tmp := os.TempDir()
	const how = "set TMPDIR to an existing, writable directory whose path consists of letters, digits and / . _ - + only, for example TMPDIR=/tmp"
	if !filepath.IsAbs(tmp) {
		return errs.New(errs.Unsupported, "batch file delivery cannot use the temporary directory %q: it is not an absolute path", tmp).WithHint(how)
	}
	if !safePath(tmp) {
		return errs.New(errs.Unsupported, "batch file delivery cannot use the temporary directory %q: its path contains spaces or special characters", tmp).
			WithHint("batch file paths are substituted into command arguments and must not need quoting; " + how)
	}
	st, err := os.Stat(tmp)
	if err != nil || !st.IsDir() {
		return errs.New(errs.Unsupported, "batch file delivery cannot use the temporary directory %q: it does not exist or is not a directory", tmp).WithHint(how)
	}
	probe, err := os.MkdirTemp(tmp, "openflange-probe-")
	if err != nil {
		return errs.New(errs.Unsupported, "batch file delivery cannot use the temporary directory %q: it is not writable", tmp).WithHint(how)
	}
	_ = os.Remove(probe)
	return nil
}

func newBatchFiles(parent string, limit int64) (*batchFiles, error) {
	dir := filepath.Join(parent, "batch")
	if !safePath(dir) {
		return nil, errs.New(errs.Unsupported, "batch file delivery cannot use the temporary directory %q: its path contains spaces or special characters", os.TempDir()).
			WithHint("set TMPDIR to a directory whose path consists of letters, digits and / . _ - + only, for example TMPDIR=/tmp")
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return nil, errs.New(errs.Runtime, "cannot create the directory for batch files in the temporary directory").
			WithHint("check that TMPDIR is writable and has free space")
	}
	if limit <= 0 {
		limit = DefaultMaxBatchFileBytes
	}
	return &batchFiles{dir: dir, limit: limit, open: map[int]*spoolFile{}}, nil
}

func (b *batchFiles) in(k int) string { return filepath.Join(b.dir, fmt.Sprintf("%06d.in.ndjson", k)) }
func (b *batchFiles) out(k int) string {
	return filepath.Join(b.dir, fmt.Sprintf("%06d.out.ndjson", k))
}

// spool appends items to the input file of slice k (stream.SlicerOptions.Spool).
// It reports kept: the file is the only copy of the slice, so a large batch
// is never held in memory as well.
func (b *batchFiles) spool(k int, items []stream.Item) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return false, b.err
	}
	sf := b.open[k]
	if sf == nil {
		f, err := os.OpenFile(b.in(k), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			b.err = errs.New(errs.Runtime, "cannot create a batch file")
			return false, b.err
		}
		sf = &spoolFile{f: f, w: bufio.NewWriterSize(f, 256<<10)}
		b.open[k] = sf
	}
	for _, it := range items {
		sf.w.Write(appendCompact(sf.w.AvailableBuffer(), it.Bytes()))
		sf.w.WriteByte('\n')
	}
	return true, nil
}

// seal finishes the input file of slice k.
func (b *batchFiles) seal(k int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	sf := b.open[k]
	if sf == nil {
		return errs.New(errs.Runtime, "internal error: batch %d was not spooled", k)
	}
	delete(b.open, k)
	err := sf.w.Flush()
	if cerr := sf.f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return errs.New(errs.Runtime, "cannot write a batch file (is the temporary directory full?)")
	}
	return nil
}

// remove deletes the files of slice k.
func (b *batchFiles) remove(k int) {
	os.Remove(b.in(k))
	os.Remove(b.out(k))
}

// close releases file handles; the directory is removed by its owner.
func (b *batchFiles) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.err = errs.New(errs.Runtime, "batch files are closed")
	for k, sf := range b.open {
		sf.f.Close()
		delete(b.open, k)
	}
}

// limited fails with E_RESOURCE once more than limit bytes were read.
type limited struct {
	r     io.Reader
	left  int64
	limit int64
}

func (l *limited) Read(p []byte) (int, error) {
	n, err := l.r.Read(p)
	l.left -= int64(n)
	if l.left < 0 {
		return n, errs.New(errs.Resource, "a batch produced more than %d bytes of output", l.limit).
			WithHint("lower `batch.maxItems`, or raise the runner's batch output limit")
	}
	return n, err
}

// copyNDJSON validates r as NDJSON (one item per line) and writes the items
// to out (which may be nil). It returns the number of items.
func copyNDJSON(ctx context.Context, r io.Reader, limit int64, out stream.Writer) (int, error) {
	dec := stream.NewNDJSONReader(&limited{r: r, left: limit, limit: limit})
	n := 0
	for {
		b, err := dec.Read(ctx)
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		n += b.Len()
		if out != nil {
			if err := out.Write(ctx, b); err != nil {
				return n, err
			}
		}
	}
}

// collect reads the output file of slice k into out.
func (b *batchFiles) collect(ctx context.Context, k int, out stream.Writer) (int, error) {
	f, err := os.Open(b.out(k))
	if err != nil {
		return 0, errs.New(errs.Runtime, "batch %d: the program did not write its output file", k+1).
			WithHint("write the batch's output as NDJSON to the `output` path (an empty file for no output) before acknowledging")
	}
	defer f.Close()
	n, err := copyNDJSON(ctx, f, b.limit, out)
	if e := errs.As(err, errs.Format); err != nil && e != nil && e.Code == errs.Format {
		return n, errs.New(errs.Format, "batch %d output file: %s", k+1, e.Message)
	}
	return n, err
}

// ---- long-running process: request/answer transport ------------------------

type sentSlice struct{ k, items int }

// batchTransport frames slices for one long-running process.
type batchTransport struct {
	node     *adapter.Node
	files    *batchFiles // nil for delivery lines
	oneToOne bool
	hasOut   bool // an output port is bound to standard output
	usage    func(map[string]any)
	sent     chan sentSlice // the slice in flight (capacity 1)
	ack      chan struct{}
	answers  int
	buf      []byte
}

func newBatchTransport(n *adapter.Node, p *prepared, nio *adapter.IO, files *batchFiles) *batchTransport {
	t := &batchTransport{node: n, files: files, oneToOne: n.Manifest.Cardinality == manifest.CardinalityOneToOne && p.stdout != "" && nio.Enabled(p.stdout),
		hasOut: p.stdout != "", usage: nio.Usage, sent: make(chan sentSlice, 1), ack: make(chan struct{}, 1)}
	if files != nil {
		nio.SetSpool(files.spool)
	}
	return t
}

// feed writes one request per slice to the process and waits for its answer
// before the next. A nil return with unanswered work is caught by unanswered.
func (t *batchTransport) feed(ctx context.Context, in stream.Reader, w io.Writer) error {
	for k := 0; ; k++ {
		b, err := in.Read(ctx)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		line := t.buf[:0]
		if t.files != nil {
			if err := t.files.seal(k); err != nil {
				return err
			}
			req, _ := json.Marshal(struct {
				Input  string `json:"input"`
				Output string `json:"output"`
				Items  int    `json:"items"`
			}{t.files.in(k), t.files.out(k), b.Len()})
			line = append(line, req...)
		} else {
			line = append(line, '[')
			for i, it := range b.All() {
				if i > 0 {
					line = append(line, ',')
				}
				line = appendCompact(line, it.Bytes())
			}
			line = append(line, ']')
		}
		line = append(line, '\n')
		t.buf = line
		t.sent <- sentSlice{k, b.Len()}
		if _, err := w.Write(line); err != nil {
			return nil // the process closed stdin or exited; its exit status decides
		}
		select {
		case <-t.ack:
		case <-ctx.Done():
			return nil
		}
	}
}

// drain reads the process's answers: one line per request. out may be nil
// (the output is not connected).
func (t *batchTransport) drain(ctx context.Context, r io.Reader, out stream.Writer) error {
	lines := stream.NewNDJSONReader(r)
	for {
		b, err := lines.Read(ctx)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		for _, line := range b.All() {
			t.answers++
			var s sentSlice
			select {
			case s = <-t.sent:
			default:
				return errs.New(errs.Runtime, "output line %d answers no batch", t.answers).
					WithHint("in batch mode the program writes exactly one line per batch it received")
			}
			var n int
			if t.files != nil {
				n, err = t.fileAnswer(ctx, s, line, out)
			} else {
				n, err = t.lineAnswer(ctx, line, out)
			}
			if err != nil {
				return err
			}
			if t.oneToOne && n != s.items {
				return errs.New(errs.Runtime, "cardinality one-to-one: batch %d has %d output items for %d input items", s.k+1, n, s.items).
					WithHint("in batch mode a one-to-one pipe answers every batch with exactly as many items, in the same order")
			}
			t.ack <- struct{}{}
		}
	}
}

func (t *batchTransport) lineAnswer(ctx context.Context, line stream.Item, out stream.Writer) (int, error) {
	elems, ok, err := line.ValidElements() // the line reader has validated it
	if err != nil {
		return 0, errs.New(errs.Format, "output line %d: %s", t.answers, errs.As(err, errs.Format).Message)
	}
	if !ok {
		return 0, errs.New(errs.Format, "output line %d is not a JSON array: %s", t.answers, clip(line.Bytes(), 60)).
			WithHint("in batch mode every output line is a JSON array of items (possibly `[]`); an item that is itself an array is written inside one: `[[1,2,3]]`")
	}
	if len(elems) > 0 && !t.hasOut {
		return 0, errs.New(errs.Runtime, "output line %d has %d items, but the pipe has no output on standard output", t.answers, len(elems)).
			WithHint("answer every batch with `[]`")
	}
	if len(elems) > 0 && out != nil {
		if err := out.Write(ctx, stream.NewBatch(elems)); err != nil {
			return 0, err
		}
	}
	return len(elems), nil
}

func (t *batchTransport) fileAnswer(ctx context.Context, s sentSlice, line stream.Item, out stream.Writer) (int, error) {
	var ans struct {
		OK    *bool          `json:"ok"`
		Error string         `json:"error"`
		Usage map[string]any `json:"usage"`
	}
	if err := json.Unmarshal(line.Bytes(), &ans); err != nil || ans.OK == nil {
		return 0, errs.New(errs.Protocol, "output line %d is not a batch acknowledgement: %s", t.answers, clip(line.Bytes(), 60)).
			WithHint("with file delivery the program answers each batch with one line `{\"ok\": true}` and writes its items to the output file")
	}
	if !*ans.OK {
		msg := ans.Error
		if msg == "" {
			msg = "no reason given"
		}
		return 0, errs.New(errs.Runtime, "the program reported that batch %d failed: %s", s.k+1, clip([]byte(msg), 500))
	}
	if ans.Usage != nil && t.usage != nil {
		t.usage(ans.Usage)
	}
	var n int
	var err error
	if t.hasOut {
		n, err = t.files.collect(ctx, s.k, out)
	}
	t.files.remove(s.k)
	return n, err
}

// unanswered reports a request that never got its answer; call it when the
// process has exited successfully.
func (t *batchTransport) unanswered() error {
	select {
	case s := <-t.sent:
		return errs.New(errs.Runtime, "the program exited without answering batch %d (%d items)", s.k+1, s.items).
			WithHint("in batch mode the program writes exactly one line per batch it received")
	default:
		return nil
	}
}

// appendCompact appends one JSON item, dropping any raw line break so that
// the line stays one line (line breaks inside strings are always escaped).
func appendCompact(dst, item []byte) []byte {
	if bytes.IndexByte(item, '\n') < 0 && bytes.IndexByte(item, '\r') < 0 {
		return append(dst, item...)
	}
	for _, c := range item {
		if c != '\n' && c != '\r' {
			dst = append(dst, c)
		}
	}
	return dst
}

func clip(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "…"
}

// ---- per-batch invocation ---------------------------------------------------

// runPerBatch starts the command once per slice with the placeholders
// substituted. Standard input is empty. The slice's output is the output
// file when the command names {batch.output} (standard output must then stay
// empty), otherwise standard output as plain NDJSON.
func (a *Adapter) runPerBatch(ctx context.Context, n *adapter.Node, nio *adapter.IO, p *prepared, env []string, files *batchFiles, grace time.Duration) error {
	m := n.Manifest
	nio.SetSpool(files.spool)
	in := nio.BatchIn(n)
	var out stream.Writer
	if p.stdout != "" && nio.Enabled(p.stdout) {
		out = nio.Out(p.stdout)
	}
	oneToOne := m.Cardinality == manifest.CardinalityOneToOne && out != nil
	name := filepath.Base(p.argv[0])
	for k := 0; ; k++ {
		b, err := in.Read(ctx)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := files.seal(k); err != nil {
			return err
		}
		argv := manifest.ExpandBatchCommand(p.argv, files.in(k), files.out(k))
		cmd := osexec.Command(argv[0], argv[1:]...)
		cmd.Env = env
		if m.Dir != "" {
			cmd.Dir = m.Dir
		}
		setProcAttr(cmd)
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			return errs.New(errs.Runtime, "cannot create stdout pipe")
		}
		tail := &tailBuffer{max: 4096}
		cmd.Stderr = &lineLogger{tail: tail, nio: nio}
		if err := cmd.Start(); err != nil {
			return errs.New(errs.Runtime, "cannot start %s: %s", name, startErr(err))
		}
		exited := make(chan struct{})
		killed := make(chan struct{})
		go func() { // cancellation: SIGTERM to the process group, SIGKILL after the grace period
			defer close(killed)
			select {
			case <-exited:
				return
			case <-ctx.Done():
			}
			terminate(cmd)
			timer := time.NewTimer(grace)
			defer timer.Stop()
			select {
			case <-exited:
			case <-timer.C:
				kill(cmd)
			}
		}()
		var items int
		var outErr error
		if p.perBatchOut {
			var probe [1]byte
			if c, _ := io.ReadFull(stdout, probe[:]); c > 0 {
				outErr = errs.New(errs.Protocol, "%s wrote to standard output although its output goes to {batch.output}", name).
					WithHint("write diagnostics to standard error; with {batch.output} standard output must stay empty")
			}
		} else {
			items, outErr = copyNDJSON(ctx, stdout, files.limit, out)
		}
		_, _ = io.Copy(io.Discard, stdout)
		waitErr := cmd.Wait()
		close(exited)
		<-killed
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case waitErr != nil:
			var xe *osexec.ExitError
			if !errors.As(waitErr, &xe) {
				return errs.New(errs.Runtime, "waiting for %s failed", name)
			}
			e := errs.New(errs.Runtime, "%s %s (batch %d)", name, exitDescription(xe), k+1)
			if t := tail.String(); t != "" {
				e = e.WithDetail("stderr", t)
				e.Message += ": " + lastLine(t)
			}
			return e
		case outErr != nil:
			return outErr
		}
		if p.perBatchOut && p.stdout != "" {
			if items, err = files.collect(ctx, k, out); err != nil {
				return err
			}
		}
		files.remove(k)
		if oneToOne && items != b.Len() {
			return errs.New(errs.Runtime, "cardinality one-to-one: batch %d has %d output items for %d input items", k+1, items, b.Len()).
				WithHint("in batch mode a one-to-one pipe answers every batch with exactly as many items, in the same order")
		}
	}
}

// lineLogger forwards a process's stderr to the node's diagnostics, line by
// line, and keeps its tail for error messages.
type lineLogger struct {
	tail *tailBuffer
	nio  *adapter.IO
	part []byte
}

func (l *lineLogger) Write(p []byte) (int, error) {
	l.part = append(l.part, p...)
	for {
		i := bytes.IndexByte(l.part, '\n')
		if i < 0 {
			if len(l.part) > 8192 {
				l.part = l.part[:0] // drop an over-long line
			}
			return len(p), nil
		}
		if line := bytes.ToValidUTF8(bytes.TrimRight(l.part[:i], "\r"), []byte("�")); len(line) > 0 {
			l.tail.add(line)
			l.nio.Logf("info", "%s", line)
		}
		l.part = l.part[i+1:]
	}
}
