package manifest

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/internal/safeyaml"
)

// Package describes the pipes found in a package directory.
type Package struct {
	Root    string   // absolute package root
	Default string   // manifest path of the default pipe ("" if none)
	Pipes   []string // manifest paths of every pipe, sorted, including Default
	Index   string   // openflange.yaml path when present
}

// maxDiscovered bounds how many manifests discovery will return.
const maxDiscovered = 10000

// Discover finds the pipes of the package rooted at dir:
//  1. an `openflange.yaml` index (`default`, `pipes`) is authoritative;
//  2. otherwise an npm `package.json` with `"openflange": {"manifest": ...}`
//     names the default pipe;
//  3. otherwise OPENFLANGE.md at the root is the default pipe;
//
// and, unless an index lists pipes explicitly, every sub-directory containing
// an OPENFLANGE.md is an additional pipe (node_modules, dot-directories and
// symlinked directories are skipped).
func Discover(dir string) (*Package, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, errs.New(errs.Path, "cannot resolve %q: %v", dir, err)
	}
	if st, err := os.Stat(root); err != nil || !st.IsDir() {
		return nil, errs.New(errs.Manifest, "%s is not a directory", dir)
	}
	pkg := &Package{Root: root}
	explicit := false
	indexPath := filepath.Join(root, IndexName)
	if raw, err := os.ReadFile(indexPath); err == nil {
		pkg.Index = indexPath
		doc, err := safeyaml.Parse(raw, safeyaml.Options{File: indexPath})
		if err != nil {
			return nil, err
		}
		d := &safeyaml.Decoder{Doc: doc, Code: errs.Manifest}
		m := d.Map(doc.Value, "")
		d.Known(m, "", true, "spec", "default", "pipes")
		if spec := d.ReqStr(m, "", "spec"); spec != "" && spec != PackageSpec {
			d.Errf(errs.Manifest, "spec", "unsupported spec %q; expected %q", spec, PackageSpec)
		}
		resolve := func(rel, path string) string {
			p, err := SafeJoin(root, root, rel)
			if err != nil {
				e := errs.As(err, errs.Path)
				d.Errf(e.Code, path, "%s", e.Message)
				return ""
			}
			mp, err := manifestFile(p)
			if err != nil {
				d.Errf(errs.Manifest, path, "%s", errs.As(err, errs.Manifest).Message)
				return ""
			}
			return mp
		}
		if def := d.Str(m, "", "default"); def != "" {
			pkg.Default = resolve(def, "default")
		}
		if _, ok := m["pipes"]; ok {
			explicit = true
			for i, rel := range d.StrList(m, "", "pipes") {
				if p := resolve(rel, safeyaml.Index("pipes", i)); p != "" {
					pkg.Pipes = append(pkg.Pipes, p)
				}
			}
		}
		if err := d.Errs.Err(); err != nil {
			return nil, err
		}
	}
	if pkg.Default == "" {
		if raw, err := readBounded(filepath.Join(root, "package.json"), safeyaml.MaxSize, errs.Manifest); err == nil {
			var pj struct {
				OpenFlange struct {
					Manifest string `json:"manifest"`
				} `json:"openflange"`
			}
			if json.Unmarshal(raw, &pj) == nil && pj.OpenFlange.Manifest != "" {
				p, err := SafeJoin(root, root, pj.OpenFlange.Manifest)
				if err != nil {
					return nil, errs.As(err, errs.Path).At(filepath.Join(root, "package.json"), 0, 0).WithPath("openflange.manifest")
				}
				mp, err := manifestFile(p)
				if err != nil {
					return nil, errs.As(err, errs.Manifest).At(filepath.Join(root, "package.json"), 0, 0).WithPath("openflange.manifest")
				}
				pkg.Default = mp
			}
		}
	}
	if pkg.Default == "" {
		if p := filepath.Join(root, FileName); fileExists(p) {
			pkg.Default = p
		}
	}
	if !explicit {
		err := filepath.WalkDir(root, func(p string, de fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if de.IsDir() {
				name := de.Name()
				if p != root && (name == "node_modules" || strings.HasPrefix(name, ".")) {
					return filepath.SkipDir
				}
				if strings.Count(strings.TrimPrefix(p, root), string(filepath.Separator)) > 12 {
					return filepath.SkipDir
				}
				return nil
			}
			if de.Name() == FileName && de.Type().IsRegular() {
				pkg.Pipes = append(pkg.Pipes, p)
				if len(pkg.Pipes) > maxDiscovered {
					return errs.New(errs.Resource, "more than %d manifests under %s", maxDiscovered, root)
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if pkg.Default != "" {
		pkg.Pipes = append(pkg.Pipes, pkg.Default)
	}
	sort.Strings(pkg.Pipes)
	out := pkg.Pipes[:0]
	for i, p := range pkg.Pipes {
		if i == 0 || p != pkg.Pipes[i-1] {
			out = append(out, p)
		}
	}
	pkg.Pipes = out
	return pkg, nil
}

func fileExists(p string) bool {
	st, err := os.Stat(p)
	return err == nil && !st.IsDir()
}

func manifestFile(p string) (string, error) {
	st, err := os.Stat(p)
	if err != nil {
		return "", errs.New(errs.Manifest, "%s does not exist", p)
	}
	if !st.IsDir() {
		return p, nil
	}
	mp := filepath.Join(p, FileName)
	if !fileExists(mp) {
		return "", errs.New(errs.Manifest, "directory %s has no %s", p, FileName)
	}
	return mp, nil
}

// ManifestPath maps a pipe location to its manifest file: a file path is
// returned as is; a directory yields its default pipe (OPENFLANGE.md, or the
// default named by openflange.yaml / package.json).
func ManifestPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", errs.New(errs.Path, "cannot resolve %q: %v", path, err)
	}
	st, err := os.Stat(abs)
	if err != nil {
		return "", errs.New(errs.Manifest, "%s does not exist", path)
	}
	if !st.IsDir() {
		return abs, nil
	}
	if p := filepath.Join(abs, FileName); fileExists(p) {
		return p, nil
	}
	if fileExists(filepath.Join(abs, IndexName)) || fileExists(filepath.Join(abs, "package.json")) {
		pkg, err := Discover(abs)
		if err != nil {
			return "", err
		}
		if pkg.Default != "" {
			return pkg.Default, nil
		}
	}
	return "", errs.New(errs.Manifest, "directory %s has no %s (and no default pipe in %s or package.json)", path, FileName, IndexName)
}
