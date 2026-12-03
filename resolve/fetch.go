package resolve

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safehttp"
	"github.com/openflange/openflange-go/internal/semver"
	"github.com/openflange/openflange-go/manifest"
)

// DefaultTimeout bounds one fetch (npm install, git clone, HTTP request).
const DefaultTimeout = 2 * time.Minute

const networkHint = "network access is disabled for this command; run `openflange resolve` (which may fetch) and commit openflange.lock.yaml"

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:16]
}

// limitedBuffer keeps at most max bytes.
type limitedBuffer struct {
	buf bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if room := l.max - l.buf.Len(); room > 0 {
		if len(p) > room {
			l.buf.Write(p[:room])
		} else {
			l.buf.Write(p)
		}
	}
	return len(p), nil
}

// minimalEnv passes only what a fetch tool needs: no ambient secrets.
func minimalEnv(extra ...string) []string {
	var env []string
	for _, k := range []string{"PATH", "HOME", "TMPDIR", "LANG", "HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy", "SSL_CERT_FILE", "SSL_CERT_DIR"} {
		if v, ok := os.LookupEnv(k); ok {
			env = append(env, k+"="+v)
		}
	}
	return append(env, extra...)
}

// run executes a program directly (never through a shell) with a minimal
// environment and a timeout. Output is bounded.
func (r *Resolver) run(ctx context.Context, env []string, bin string, args ...string) (string, error) {
	timeout := r.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := osexec.CommandContext(cctx, bin, args...)
	cmd.Env = env
	cmd.WaitDelay = 5 * time.Second
	out := &limitedBuffer{max: 1 << 20}
	errOut := &limitedBuffer{max: 16 << 10}
	cmd.Stdout, cmd.Stderr = out, errOut
	err := cmd.Run()
	if err == nil {
		return out.buf.String(), nil
	}
	name := filepath.Base(bin)
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if cctx.Err() != nil {
		return "", errs.New(errs.Timeout, "%s did not finish within %s", name, timeout)
	}
	msg := strings.TrimSpace(errOut.buf.String())
	if i := strings.LastIndexByte(msg, '\n'); i >= 0 {
		msg = msg[i+1:]
	}
	if len(msg) > 300 {
		msg = msg[:300] + "…"
	}
	var xe *osexec.ExitError
	if !errors.As(err, &xe) {
		return "", errs.New(errs.Runtime, "cannot run %s", name)
	}
	return "", errs.New(errs.Runtime, "%s %s failed: %s", name, firstArg(args), msg)
}

func firstArg(args []string) string {
	for i := 0; i < len(args); i++ {
		if args[i] == "-c" || args[i] == "-C" {
			i++
			continue
		}
		if !strings.HasPrefix(args[i], "-") {
			return args[i]
		}
	}
	return ""
}

func (r *Resolver) tool(configured, name, what string) (string, error) {
	if configured != "" {
		return configured, nil
	}
	p, err := osexec.LookPath(name)
	if err != nil {
		return "", errs.New(errs.Unsupported, "%s references need `%s`, which was not found on PATH", what, name).
			WithHint("install %s, or vendor the pipe into the project and reference it by path", name)
	}
	return p, nil
}

// ---- npm --------------------------------------------------------------------

type npmPackageJSON struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

func readNpmPackage(dir string) (*npmPackageJSON, bool) {
	st, err := os.Lstat(dir)
	if err != nil || !st.IsDir() { // a symlinked package directory is not accepted
		return nil, false
	}
	data, err := os.ReadFile(filepath.Join(dir, "package.json"))
	if err != nil || len(data) > 1<<20 {
		return nil, false
	}
	var pj npmPackageJSON
	if json.Unmarshal(data, &pj) != nil || !semver.Valid(pj.Version) {
		return nil, false
	}
	return &pj, true
}

// NpmInstallArgs returns the npm argument vector used to install pkg@spec
// into prefix. Lifecycle scripts are never run.
func NpmInstallArgs(prefix, pkg, spec string) []string {
	target := pkg
	if spec != "" {
		target += "@" + spec
	}
	return []string{"install", "--ignore-scripts", "--no-audit", "--no-fund", "--no-save", "--prefix", prefix, target}
}

// fetchNpm makes pkg (at an exact version or range `spec`) available in the
// cache and returns its directory, exact version and dist integrity. The
// cache is keyed by exact version; a pointer file remembers what a range
// last resolved to, so that an offline run can reuse it.
func (r *Resolver) fetchNpm(ctx context.Context, pkg, spec string, refresh bool) (dir, version, revision string, err error) {
	r.fetchMu.Lock()
	defer r.fetchMu.Unlock()
	root := filepath.Join(r.cacheDir(), "npm")
	prefixOf := func(v string) string { return filepath.Join(root, shortHash(pkg+"@"+v)) }
	dirOf := func(prefix string) string { return filepath.Join(prefix, "node_modules", filepath.FromSlash(pkg)) }
	pointer := filepath.Join(root, shortHash(pkg+"@range:"+spec)+".version")
	exact := semver.Valid(spec)
	if !refresh || exact {
		v := spec
		if !exact {
			data, _ := os.ReadFile(pointer)
			v = strings.TrimSpace(string(data))
		}
		if semver.Valid(v) {
			if pj, ok := readNpmPackage(dirOf(prefixOf(v))); ok && pj.Version == v {
				return dirOf(prefixOf(v)), v, npmRevision(prefixOf(v), pkg), nil
			}
		}
	}
	if !r.AllowNetwork {
		return "", "", "", errs.New(errs.Unsupported, "npm package %s is not in the local cache and network access is disabled", pkg).WithHint("%s", networkHint)
	}
	npm, err := r.tool(r.NpmPath, "npm", "npm:")
	if err != nil {
		return "", "", "", err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return "", "", "", errs.New(errs.Runtime, "cannot create the npm cache directory %s", root)
	}
	tmp, terr := os.MkdirTemp(root, "install-")
	if terr != nil {
		return "", "", "", errs.New(errs.Runtime, "cannot create a temporary install directory")
	}
	defer os.RemoveAll(tmp)
	if _, err := r.run(ctx, minimalEnv(), npm, NpmInstallArgs(tmp, pkg, spec)...); err != nil {
		e := errs.As(err, errs.Runtime)
		if e.Code == errs.Runtime {
			return "", "", "", errs.New(errs.Ref, "cannot install npm package %s@%s: %s", pkg, spec, e.Message)
		}
		return "", "", "", err
	}
	pj, ok := readNpmPackage(dirOf(tmp))
	if !ok || (exact && pj.Version != spec) {
		return "", "", "", errs.New(errs.Ref, "npm did not install a usable package %s@%s", pkg, spec)
	}
	prefix := prefixOf(pj.Version)
	os.RemoveAll(prefix)
	if err := os.Rename(tmp, prefix); err != nil {
		return "", "", "", errs.New(errs.Runtime, "cannot move the installed package into the cache")
	}
	if !exact {
		if err := os.WriteFile(pointer, []byte(pj.Version+"\n"), 0o644); err != nil {
			return "", "", "", errs.New(errs.Runtime, "cannot record the resolved npm version")
		}
	}
	return dirOf(prefix), pj.Version, npmRevision(prefix, pkg), nil
}

// npmRevision reads the dist integrity npm recorded for the package.
func npmRevision(prefix, pkg string) string {
	data, err := os.ReadFile(filepath.Join(prefix, "node_modules", ".package-lock.json"))
	if err != nil || len(data) > 16<<20 {
		return ""
	}
	var pl struct {
		Packages map[string]struct {
			Integrity string `json:"integrity"`
		} `json:"packages"`
	}
	if json.Unmarshal(data, &pl) != nil {
		return ""
	}
	return pl.Packages["node_modules/"+pkg].Integrity
}

// ---- git --------------------------------------------------------------------

func (r *Resolver) gitEnv() []string {
	return minimalEnv("GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_ASKPASS=/bin/false", "GIT_LFS_SKIP_SMUDGE=1")
}

func (r *Resolver) gitConfig() []string {
	allow := "never"
	if r.AllowInsecureGit {
		allow = "always"
	}
	return []string{"-c", "core.hooksPath=/dev/null", "-c", "protocol.file.allow=" + allow, "-c", "protocol.ext.allow=never",
		"-c", "core.symlinks=false", "-c", "advice.detachedHead=false"}
}

// GitCloneArgs returns the git argument vector for a shallow clone of url at
// ref ("" = default branch) into dest.
func (r *Resolver) GitCloneArgs(url, ref, dest string) []string {
	args := append(r.gitConfig(), "clone", "--depth", "1", "--no-tags", "--single-branch")
	if ref != "" {
		args = append(args, "--branch", ref)
	}
	return append(args, "--", url, dest)
}

// fetchGit makes the repository at url (at ref: branch, tag, full commit or
// "" for the default branch) available in the cache and returns the checkout
// directory and its commit.
func (r *Resolver) fetchGit(ctx context.Context, url, ref string, refresh bool) (dir, commit string, err error) {
	isFile := strings.HasPrefix(url, "file://")
	if isFile && !r.AllowInsecureGit {
		return "", "", errs.New(errs.Ref, "git references must use https:// URLs")
	}
	// the cache is keyed by commit; a pointer file remembers what a branch,
	// tag or the default branch last resolved to
	root := filepath.Join(r.cacheDir(), "git")
	destOf := func(c string) string { return filepath.Join(root, shortHash(url+"#"+c)) }
	pointer := filepath.Join(root, shortHash(url+"#ref:"+ref)+".commit")
	r.fetchMu.Lock()
	defer r.fetchMu.Unlock()
	if !refresh || IsCommit(ref) {
		c := ref
		if !IsCommit(ref) {
			data, _ := os.ReadFile(pointer)
			c = strings.TrimSpace(string(data))
		}
		if IsCommit(c) {
			if data, rerr := os.ReadFile(destOf(c) + ".ok"); rerr == nil && strings.TrimSpace(string(data)) == c {
				if st, serr := os.Lstat(destOf(c)); serr == nil && st.IsDir() {
					return destOf(c), c, nil
				}
			}
		}
	}
	if !isFile && !r.AllowNetwork {
		return "", "", errs.New(errs.Unsupported, "git repository %s is not in the local cache and network access is disabled", url).WithHint("%s", networkHint)
	}
	git, err := r.tool(r.GitPath, "git", "git:")
	if err != nil {
		return "", "", err
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return "", "", errs.New(errs.Runtime, "cannot create the git cache directory")
	}
	tmp, terr := os.MkdirTemp(root, "clone-")
	if terr != nil {
		return "", "", errs.New(errs.Runtime, "cannot create a temporary clone directory")
	}
	defer os.RemoveAll(tmp)
	work := filepath.Join(tmp, "repo")
	env := r.gitEnv()
	fail := func(err error) (string, string, error) {
		e := errs.As(err, errs.Runtime)
		if e.Code == errs.Runtime {
			what := url
			if ref != "" {
				what += "#" + ref
			}
			return "", "", errs.New(errs.Ref, "cannot fetch git repository %s: %s", what, e.Message)
		}
		return "", "", err
	}
	if IsCommit(ref) {
		cfg := r.gitConfig()
		steps := [][]string{
			append(append([]string{}, cfg...), "init", "--quiet", work),
			append(append([]string{}, cfg...), "-C", work, "remote", "add", "origin", "--", url),
			append(append([]string{}, cfg...), "-C", work, "fetch", "--depth", "1", "--no-tags", "origin", ref),
			append(append([]string{}, cfg...), "-C", work, "checkout", "--quiet", "--detach", "FETCH_HEAD"),
		}
		for _, a := range steps {
			if _, err := r.run(ctx, env, git, a...); err != nil {
				return fail(err)
			}
		}
	} else if _, err := r.run(ctx, env, git, r.GitCloneArgs(url, ref, work)...); err != nil {
		return fail(err)
	}
	out, err := r.run(ctx, env, git, append(r.gitConfig(), "-C", work, "rev-parse", "HEAD")...)
	if err != nil {
		return fail(err)
	}
	commit = strings.TrimSpace(out)
	if !IsCommit(commit) || (IsCommit(ref) && commit != ref) {
		return "", "", errs.New(errs.Ref, "git repository %s did not yield the expected commit", url)
	}
	dest := destOf(commit)
	os.RemoveAll(dest)
	if err := os.Rename(work, dest); err != nil {
		return "", "", errs.New(errs.Runtime, "cannot move the clone into the cache")
	}
	if err := os.WriteFile(dest+".ok", []byte(commit+"\n"), 0o644); err != nil {
		return "", "", errs.New(errs.Runtime, "cannot record the cached commit")
	}
	if !IsCommit(ref) {
		if err := os.WriteFile(pointer, []byte(commit+"\n"), 0o644); err != nil {
			return "", "", errs.New(errs.Runtime, "cannot record the resolved commit")
		}
	}
	return dest, commit, nil
}

// ---- remote HTTP pipes -------------------------------------------------------

// Remote is the fetched definition of a remote HTTP pipe.
type Remote struct {
	URL string
	// Manifest is built from the served definition (no attribution check).
	Manifest *manifest.Manifest
	// Revision is the revision the server reports ("" if none).
	Revision string
	// Integrity is sha256 over the exact served response body.
	Integrity string
	// Body is the served definition.
	Body []byte
}

// MaxDefinitionBytes bounds a remote pipe definition.
const MaxDefinitionBytes = 1 << 20

// FetchRemote fetches and validates the definition of a remote HTTP pipe
// (`GET {base}/pipes/{id}`) with bounded, SSRF-safe HTTP. The returned
// manifest is the contract as the server describes it; Resolve turns it into
// a pipe that the HTTP Pipe Protocol adapter executes on that server.
func (r *Resolver) FetchRemote(ctx context.Context, rawURL string) (*Remote, error) {
	if !r.AllowNetwork {
		return nil, errs.New(errs.Unsupported, "remote pipe %s cannot be fetched: network access is disabled", rawURL).WithHint("%s", networkHint)
	}
	return r.fetchRemote(ctx, rawURL)
}

// RemoteBase splits a remote pipe URL (`{base}/pipes/{id}`) into the server
// base URL, the pipe id and the server's host and host:port.
func RemoteBase(rawURL string) (base, id, host, hostport string, err error) {
	pr, err := ParseRef(rawURL)
	if err != nil {
		return "", "", "", "", err
	}
	if pr.Kind != HTTP {
		return "", "", "", "", errs.New(errs.Ref, "%q is not a remote pipe URL", rawURL)
	}
	u, perr := safehttp.CheckURL(rawURL)
	if perr != nil {
		return "", "", "", "", errs.New(errs.Ref, "%s", errs.As(perr, errs.Ref).Message)
	}
	trimmed := strings.TrimSuffix(rawURL, "/")
	base = strings.TrimSuffix(trimmed, "/pipes/"+pr.PipeID)
	return base, pr.PipeID, strings.ToLower(u.Hostname()), safehttp.HostPort(u), nil
}

func (r *Resolver) fetchRemote(ctx context.Context, rawURL string) (*Remote, error) {
	_, pipeID, _, hostport, err := RemoteBase(rawURL)
	if err != nil {
		return nil, err
	}
	pr := Ref{PipeID: pipeID}
	timeout := r.Timeout
	if timeout <= 0 || timeout > 30*time.Second {
		timeout = 30 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	header := map[string][]string{"Accept": {"application/json"}}
	token := ""
	if r.Credentials != nil {
		token, _ = r.Credentials(hostport)
	}
	if token != "" {
		// CheckURL admits plain http for loopback only, so the credential
		// never travels in clear text to another host
		header["Authorization"] = []string{"Bearer " + token}
	}
	// a request that carries a credential follows no redirect at all
	c := safehttp.New(safehttp.Options{Timeout: timeout, MaxBytes: MaxDefinitionBytes, NoRedirects: token != ""})
	defer c.CloseIdleConnections()
	body, resp, err := c.Get(cctx, rawURL, header)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		e := errs.As(err, errs.Runtime)
		out := errs.New(errs.Ref, "cannot fetch the definition of remote pipe %s: %s", rawURL, e.Message)
		if resp != nil && resp.StatusCode == 401 {
			out = errs.New(errs.Permission, "the server of remote pipe %s requires a bearer token (HTTP 401)", rawURL).
				WithHint("pass `--credential %s=<SECRET_REF>`; SECRET_REF names an environment variable of the runner that holds the token", hostport)
			if token != "" {
				out = errs.New(errs.Permission, "the server of remote pipe %s rejected the credential (HTTP 401)", rawURL).
					WithHint("check the secret given with `--credential %s=...`; its value is never shown", hostport)
			}
		}
		return nil, out
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var def map[string]any
	if err := dec.Decode(&def); err != nil {
		return nil, errs.New(errs.Manifest, "remote pipe %s did not serve a JSON definition", rawURL)
	}
	m, err := manifest.FromDefinition(def, rawURL)
	if err != nil {
		return nil, err
	}
	if m.ID != pr.PipeID {
		return nil, errs.New(errs.Manifest, "remote pipe %s serves a definition with id %q", rawURL, m.ID)
	}
	rev := ""
	switch t := def["revision"].(type) {
	case string:
		rev = t
	case json.Number:
		rev = t.String()
	}
	return &Remote{URL: rawURL, Manifest: m, Revision: rev, Integrity: BytesIntegrity(body), Body: body}, nil
}
