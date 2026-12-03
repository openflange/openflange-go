package manifest

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/openflange/openflange-go/errs"
)

func within(root, p string) bool {
	if root == p {
		return true
	}
	rel, err := filepath.Rel(root, p)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

// Within reports whether path p is root or lies beneath it (lexically).
func Within(root, p string) bool { return within(filepath.Clean(root), filepath.Clean(p)) }

// evalExisting resolves symlinks of the longest existing prefix of p.
func evalExisting(p string) string {
	p = filepath.Clean(p)
	rest := ""
	cur := p
	for {
		if real, err := filepath.EvalSymlinks(cur); err == nil {
			return filepath.Join(real, rest)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return p
		}
		rest = filepath.Join(filepath.Base(cur), rest)
		cur = parent
	}
}

// SafeJoin resolves the relative path rel against dir and guarantees that the
// result stays inside root: absolute paths, `..` traversal out of root and
// symlinks leading out of root are rejected with E_PATH.
func SafeJoin(root, dir, rel string) (string, error) {
	if rel == "" {
		return "", errs.New(errs.Path, "empty path")
	}
	if strings.ContainsRune(rel, 0) {
		return "", errs.New(errs.Path, "path contains a NUL byte")
	}
	if strings.ContainsRune(rel, '\\') {
		return "", errs.New(errs.Path, "path %q contains a backslash; use forward slashes", rel)
	}
	if strings.Contains(rel, "://") {
		return "", errs.New(errs.Path, "path %q has a scheme prefix; paths are relative to the manifest", rel)
	}
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") || strings.HasPrefix(rel, `\`) || (len(rel) > 1 && rel[1] == ':') {
		return "", errs.New(errs.Path, "absolute path %q is not allowed; paths are relative to the manifest", rel)
	}
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return "", errs.New(errs.Path, "cannot resolve package root: %v", err)
	}
	dirAbs, err := filepath.Abs(dir)
	if err != nil {
		return "", errs.New(errs.Path, "cannot resolve directory: %v", err)
	}
	joined := filepath.Join(dirAbs, filepath.FromSlash(rel))
	if !within(rootAbs, joined) {
		return "", errs.New(errs.Path, "path %q escapes the package root", rel)
	}
	if !within(evalExisting(rootAbs), evalExisting(joined)) {
		return "", errs.New(errs.Path, "path %q escapes the package root through a symbolic link", rel)
	}
	return joined, nil
}

// readBounded reads a file of at most limit bytes.
func readBounded(path string, limit int64, code errs.Code) ([]byte, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, errs.New(code, "cannot read %s: %v", path, errShort(err))
	}
	if st.IsDir() {
		return nil, errs.New(code, "%s is a directory", path)
	}
	if st.Size() > limit {
		return nil, errs.New(code, "%s is %d bytes; the limit is %d", path, st.Size(), limit)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, errs.New(code, "cannot read %s: %v", path, errShort(err))
	}
	return b, nil
}

func errShort(err error) string {
	if pe, ok := err.(*os.PathError); ok {
		return pe.Err.Error()
	}
	return err.Error()
}
