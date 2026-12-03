// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strings"
)

// The dataset is a fixed pseudo-random sequence of records; a cell that is
// measured with n records reads the first n of them.
//
//	{"id":17,"name":" Grace Hopper  ","qty":3,"unitCents":1250}
//
// id counts from 1; name is "<first> <last>" in mixed case with 0–2 spaces
// before and after (ASCII only, so every runtime trims and upper-cases it the
// same way); qty is 1–20; unitCents is 100–99,999. The generator is PCG
// (math/rand/v2) seeded with datasetSeed.
const (
	datasetSeed1 = 20261203
	datasetSeed2 = 0x0F1A46E
	maxRecords   = 1_000_000
)

var (
	firstNames = strings.Fields("Ada Grace Alan Edsger Barbara Donald Margaret Dennis Ken Linus Frances Jean Tim Radia Leslie Niklaus John Hedy Katherine Claude")
	lastNames  = strings.Fields("Lovelace Hopper Turing Dijkstra Liskov Knuth Hamilton Ritchie Thompson Torvalds Allen Bartik Lee Perlman Lamport Wirth Backus Lamarr Johnson Shannon")
	spaces     = []string{"", " ", "  "}
)

type record struct {
	ID        int
	Name      string
	Qty       int
	UnitCents int
}

// generator yields the records of the dataset in order.
type generator struct {
	r  *rand.Rand
	id int
}

func newGenerator() *generator {
	return &generator{r: rand.New(rand.NewPCG(datasetSeed1, datasetSeed2))}
}

func (g *generator) next() record {
	g.id++
	r := g.r
	name := spaces[r.IntN(3)] + firstNames[r.IntN(len(firstNames))] + " " + lastNames[r.IntN(len(lastNames))] + spaces[r.IntN(3)]
	if r.IntN(4) == 0 {
		name = strings.ToLower(name)
	}
	return record{ID: g.id, Name: name, Qty: 1 + r.IntN(20), UnitCents: 100 + r.IntN(99_900)}
}

// input is the record as an input line (without the line feed).
func (r record) input() string {
	return fmt.Sprintf(`{"id":%d,"name":"%s","qty":%d,"unitCents":%d}`, r.ID, r.Name, r.Qty, r.UnitCents)
}

// tidy is the reference implementation of the benchmark's transformation —
// the oracle every pipe's output is compared with, byte for byte:
//
//	name       trimmed and upper-cased
//	nameLength its length
//	total      qty × unitCents
//	tier       "A" from 500,000, "B" from 50,000, otherwise "C"
func (r record) tidy() string {
	name := strings.ToUpper(strings.TrimSpace(r.Name))
	total := r.Qty * r.UnitCents
	tier := "C"
	switch {
	case total >= 500_000:
		tier = "A"
	case total >= 50_000:
		tier = "B"
	}
	return fmt.Sprintf(`{"id":%d,"name":"%s","nameLength":%d,"total":%d,"tier":"%s"}`, r.ID, name, len(name), total, tier)
}

// writeDataset writes the first n records to path and returns the SHA-256 of
// the expected output and the size of the input in bytes.
func writeDataset(path string, n int) (expected string, bytes int64, err error) {
	f, err := os.Create(path)
	if err != nil {
		return "", 0, err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	h := sha256.New()
	g := newGenerator()
	for i := 0; i < n; i++ {
		r := g.next()
		k, _ := w.WriteString(r.input())
		w.WriteByte('\n')
		bytes += int64(k) + 1
		io.WriteString(h, r.tidy())
		h.Write([]byte{'\n'})
	}
	if err = w.Flush(); err == nil {
		err = f.Close()
	} else {
		f.Close()
	}
	return hex.EncodeToString(h.Sum(nil)), bytes, err
}

// hashFile returns the SHA-256 of a file and its number of lines.
func hashFile(path string) (sum string, lines int, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for {
		k, rerr := f.Read(buf)
		for _, c := range buf[:k] {
			if c == '\n' {
				lines++
			}
		}
		h.Write(buf[:k])
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return "", 0, rerr
		}
	}
	return hex.EncodeToString(h.Sum(nil)), lines, nil
}
