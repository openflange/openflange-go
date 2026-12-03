package openflange

import (
	"runtime/debug"
	"testing"
)

func TestVersionFrom(t *testing.T) {
	main := func(v string) *debug.BuildInfo {
		return &debug.BuildInfo{Main: debug.Module{Path: modulePath, Version: v}}
	}
	for v, want := range map[string]string{
		"v0.0.1":                               "0.0.1",
		"v1.2.3-rc.1":                          "1.2.3-rc.1",
		"(devel)":                              BaseVersion,
		"":                                     BaseVersion,
		"v0.0.1+dirty":                         BaseVersion,
		"v0.0.0-20261203161423-a5f4fe5961da":   BaseVersion,
		"v0.0.2-0.20261203161423-a5f4fe5961da": BaseVersion,
		"v0.0.2-0.20261203161423-a5f4fe5961da+dirty": BaseVersion,
	} {
		if got := versionFrom(main(v)); got != want {
			t.Errorf("main module %q: got %q, want %q", v, got, want)
		}
	}
	// a program that imports the module reports the dependency's version
	dep := &debug.BuildInfo{Main: debug.Module{Path: "example.com/app", Version: "v9.9.9"},
		Deps: []*debug.Module{{Path: modulePath, Version: "v0.0.1"}}}
	if got := versionFrom(dep); got != "0.0.1" {
		t.Errorf("dependency: got %q", got)
	}
	dep.Deps[0].Replace = &debug.Module{Path: "../openflange-go"}
	if got := versionFrom(dep); got != BaseVersion {
		t.Errorf("replaced dependency: got %q", got)
	}
}
