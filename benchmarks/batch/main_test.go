// SPDX-License-Identifier: Apache-2.0

package main

import (
	"path/filepath"
	"strings"
	"testing"
)

// The dataset and the reference output must never change silently: published
// results name them by these hashes' inputs.
func TestDatasetIsStable(t *testing.T) {
	g := newGenerator()
	r := g.next()
	if got, want := r.input(), `{"id":1,`; !strings.HasPrefix(got, want) {
		t.Fatalf("first record %s", got)
	}
	a, _, err := writeDataset(filepath.Join(t.TempDir(), "a"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "b")
	b, size, err := writeDataset(path, 1000)
	if err != nil || a != b || size == 0 {
		t.Fatalf("not deterministic: %s %s %v", a, b, err)
	}
	if _, lines, err := hashFile(path); err != nil || lines != 1000 {
		t.Fatalf("%d lines, %v", lines, err)
	}
}

func TestTidy(t *testing.T) {
	got := record{ID: 7, Name: "  grace Hopper ", Qty: 20, UnitCents: 25000}.tidy()
	if want := `{"id":7,"name":"GRACE HOPPER","nameLength":12,"total":500000,"tier":"A"}`; got != want {
		t.Fatalf("%s", got)
	}
}

func TestRenderFromResults(t *testing.T) {
	n, avg := 100, 100.0
	res := &Results{Environment: Environment{Date: "2026-01-01T00:00:00Z", Commit: "0123456789abcdef"}, Method: Method{RunsPerCell: 3}, Cells: []Cell{
		{Scenario: "tidy", Runtime: "python", Mode: "none", N: 1000, Runs: []Run{{}}, MedianRecordsPerSec: 1234.5, Min: 1200, Max: 1300},
		{Scenario: "tidy", Runtime: "python", Mode: "lines", MaxItems: &n, N: 1000, Runs: []Run{{}}, MedianRecordsPerSec: 98765, Min: 90000, Max: 99000, AvgBatchItems: &avg, Noisy: true},
		{Scenario: "tidy", Runtime: "r", Mode: "none", Skipped: "Rscript is not on PATH"},
	}}
	md := tables(res)
	for _, want := range []string{"| Python | `lines` | 1,230 | — | — | 98,800 † |", "not measured: Rscript is not on PATH"} {
		if !strings.Contains(md, want) {
			t.Errorf("the tables lack %q:\n%s", want, md)
		}
	}
	for _, th := range []theme{light, dark} {
		for _, svg := range []string{throughputChart(res, th), slowCallChart(res, th)} {
			if !strings.HasPrefix(svg, "<svg ") || !strings.HasSuffix(svg, "</svg>\n") || strings.Contains(svg, "NaN") || strings.Contains(svg, "Inf") {
				t.Errorf("bad SVG (%s)", th.name)
			}
		}
	}
	if _, err := replaceGenerated("no markers", md); err == nil {
		t.Error("missing markers accepted")
	}
}
