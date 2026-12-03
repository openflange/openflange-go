// Package fixture provides the validate-email interoperability fixture of
// the HTTP Pipe Protocol specification (http/v0.1 §11) as a builtin pipe, and
// a counting source, for the protocol tests of this module.
package fixture

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/stream"
)

// ValidateEmailName is the builtin reference of the fixture.
const ValidateEmailName = "builtin:fixture/validate-email"

const validateEmailDoc = `---
spec: openflange.org/pipe/v0.1
id: validate-email
version: 0.1.0
title: Validate email
scope: record
inputs:
  records: {kind: records}
  lookup: {kind: records, required: false}
outputs:
  valid: {kind: records}
  rejected: {kind: records}
  stats: {kind: records, required: false}
parameters:
  strict: {type: boolean, default: false}
implementation: {type: builtin, name: "builtin:fixture/validate-email"}
---
# Validate email

Records whose text contains "@" go to ` + "`valid`" + `, the others to ` + "`rejected`" + `. A record
containing "fail" fails the pipe mid-stream. With ` + "`strict`" + `, records that
contain an upper-case letter are rejected too.

Implements the [OpenFlange](https://openflange.org/) specification.
`

const counterDoc = `---
spec: openflange.org/pipe/v0.1
id: counter
version: 0.2.0
title: Counter
outputs:
  out: {kind: records}
parameters:
  count: {type: integer, default: 3, minimum: 0}
  delayMs: {type: integer, default: 0, minimum: 0}
implementation: {type: builtin, name: "builtin:fixture/counter"}
---
# Counter

A source emitting {"n": 0} … {"n": count-1}.

Implements the [OpenFlange](https://openflange.org/) specification.
`

// Register adds the fixtures to reg and returns their manifests.
func Register(reg *adapter.Registry) (validateEmail, counter *manifest.Manifest, err error) {
	validateEmail, err = manifest.Parse([]byte(validateEmailDoc), manifest.ParseOptions{})
	if err != nil {
		return nil, nil, err
	}
	counter, err = manifest.Parse([]byte(counterDoc), manifest.ParseOptions{})
	if err != nil {
		return nil, nil, err
	}
	if err = reg.RegisterBuiltin(&adapter.Builtin{Name: ValidateEmailName, Manifest: validateEmail, Run: runValidateEmail}); err != nil {
		return nil, nil, err
	}
	err = reg.RegisterBuiltin(&adapter.Builtin{Name: "builtin:fixture/counter", Manifest: counter, Run: runCounter})
	return validateEmail, counter, err
}

func runValidateEmail(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	strict := n.Params.Bool("strict", false)
	if nio.Connected("lookup") {
		if _, err := stream.ReadAll(ctx, nio.In("lookup")); err != nil {
			return err
		}
	}
	in, valid, rejected := nio.In("records"), nio.Out("valid"), nio.Out("rejected")
	var nValid, nRejected int64
	for {
		b, err := in.Read(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		var ok, bad []stream.Item
		for _, it := range b.All() {
			raw := it.Bytes()
			if bytes.Contains(raw, []byte(`"fail"`)) {
				// deliver what precedes the failing record, then fail
				_ = valid.Write(ctx, stream.NewBatch(ok))
				_ = rejected.Write(ctx, stream.NewBatch(bad))
				return errs.New(errs.Runtime, "validate-email: lookup table is not sorted").WithPort("lookup")
			}
			good := bytes.Contains(raw, []byte("@"))
			if good && strict && bytes.ContainsAny(raw, "ABCDEFGHIJKLMNOPQRSTUVWXYZ") {
				good = false
			}
			if good {
				ok = append(ok, it)
			} else {
				bad = append(bad, it)
			}
		}
		nValid, nRejected = nValid+int64(len(ok)), nRejected+int64(len(bad))
		if err := valid.Write(ctx, stream.NewBatch(ok)); err != nil {
			return err
		}
		if err := rejected.Write(ctx, stream.NewBatch(bad)); err != nil {
			return err
		}
	}
	if nio.Enabled("stats") {
		return nio.Out("stats").Write(ctx, stream.BatchOf(stream.Raw([]byte(fmt.Sprintf(`{"valid":%d,"rejected":%d}`, nValid, nRejected)))))
	}
	return nil
}

func runCounter(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	count := n.Params.Int("count", 3)
	delay := time.Duration(n.Params.Int("delayMs", 0)) * time.Millisecond
	out := nio.Out("out")
	for i := int64(0); i < count; i++ {
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := out.Write(ctx, stream.BatchOf(stream.Raw([]byte(fmt.Sprintf(`{"n":%d}`, i))))); err != nil {
			return err
		}
	}
	return nil
}
