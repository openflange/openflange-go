// SPDX-License-Identifier: Apache-2.0

// Command validate-email is a multi-port OpenFlange pipe written against the
// CLI protocol (openflange.org/cli/v0.1) with the Go standard library only.
//
//	input   records   NDJSON records
//	output  valid     records whose `email` is a plausible address, unchanged
//	output  rejected  the others, as {"record": ..., "reason": "..."}
//	output  stats     (optional) one {"total","valid","rejected"} record at the end
//
// The runner describes the execution in the JSON file named by
// OPENFLANGE_CONFIG: which ports are enabled and where each one lives —
// stdin/stdout for the primary streams, an authenticated loopback HTTP
// endpoint for every other port (the executable GETs extra inputs and POSTs
// extra outputs).
//
// Without OPENFLANGE_CONFIG it is an ordinary Unix filter: records on stdin,
// valid records on stdout; because nobody is listening for rejects, the first
// invalid record stops it with an error instead of being dropped.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"unicode"
)

// config is the part of the execution configuration this program uses.
// Unknown members are ignored, as the protocol requires.
type config struct {
	Inputs  map[string]port `json:"inputs"`
	Outputs map[string]port `json:"outputs"`
	Token   string          `json:"token"`
}

type port struct {
	Enabled   bool   `json:"enabled"`
	Transport string `json:"transport"` // stdin | stdout | http
	URL       string `json:"url"`
	MediaType string `json:"mediaType"`
}

func main() {
	if err := run(); err != nil {
		// Diagnostics go to stderr. Never the token, never record contents.
		fmt.Fprintln(os.Stderr, "validate-email:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	// Loopback endpoints only: never send the token through a proxy.
	client := &http.Client{Transport: &http.Transport{Proxy: nil}}

	in, closeIn, err := openInput(client, cfg, "records")
	if err != nil {
		return err
	}
	defer closeIn()

	valid, err := openOutput(client, cfg, "valid")
	if err != nil {
		return err
	}
	rejected, err := openOutput(client, cfg, "rejected")
	if err != nil {
		return err
	}
	stats, err := openOutput(client, cfg, "stats")
	if err != nil {
		return err
	}

	var total, nValid, nRejected int
	reader := bufio.NewReaderSize(in, 1<<20)
	for {
		line, readErr := reader.ReadBytes('\n')
		line = bytes.TrimRight(line, "\r\n")
		if len(line) > 0 {
			total++
			reason, err := check(line)
			if err != nil {
				return fmt.Errorf("record %d: %w", total, err)
			}
			if reason == "" {
				nValid++
				// The original bytes are passed through, so numbers keep every digit.
				err = valid.writeLine(line)
			} else {
				nRejected++
				if rejected == nil {
					return fmt.Errorf("record %d is invalid (%s) and the rejected output is not connected", total, reason)
				}
				out, _ := json.Marshal(struct {
					Record json.RawMessage `json:"record"`
					Reason string          `json:"reason"`
				}{line, reason})
				err = rejected.writeLine(out)
			}
			if err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("reading records: %w", readErr)
		}
	}

	if stats != nil {
		out, _ := json.Marshal(map[string]int{"total": total, "valid": nValid, "rejected": nRejected})
		if err := stats.writeLine(out); err != nil {
			return err
		}
	}
	// Ending a POST body ends that stream; the runner answers 204.
	return errors.Join(valid.close(), rejected.close(), stats.close())
}

// check returns "" for a valid record, or the reason it is rejected. An error
// means the line is not JSON at all: that is a broken stream, not a bad record.
func check(line []byte) (string, error) {
	var value any
	if err := json.Unmarshal(line, &value); err != nil {
		return "", errors.New("not valid JSON")
	}
	record, ok := value.(map[string]any)
	if !ok {
		return "not an object", nil
	}
	email, ok := record["email"].(string)
	if !ok {
		return "email is missing or not a string", nil
	}
	if strings.Count(email, "@") != 1 {
		return "expected exactly one @", nil
	}
	local, domain, _ := strings.Cut(email, "@")
	switch {
	case local == "":
		return "empty local part", nil
	case domain == "":
		return "empty domain", nil
	case strings.IndexFunc(email, unicode.IsSpace) >= 0:
		return "contains whitespace", nil
	}
	return "", nil
}

// loadConfig reads the file named by OPENFLANGE_CONFIG. Without it the
// program behaves as a plain filter: records on stdin, valid on stdout.
func loadConfig() (*config, error) {
	path := os.Getenv("OPENFLANGE_CONFIG")
	if path == "" {
		return &config{
			Inputs:  map[string]port{"records": {Enabled: true, Transport: "stdin"}},
			Outputs: map[string]port{"valid": {Enabled: true, Transport: "stdout"}},
		}, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading OPENFLANGE_CONFIG: %w", err)
	}
	var cfg config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("OPENFLANGE_CONFIG is not valid JSON: %w", err)
	}
	return &cfg, nil
}

func openInput(client *http.Client, cfg *config, name string) (io.Reader, func(), error) {
	p := cfg.Inputs[name]
	switch {
	case !p.Enabled:
		return strings.NewReader(""), func() {}, nil
	case p.Transport == "stdin":
		return os.Stdin, func() {}, nil
	case p.Transport == "http":
		req, err := http.NewRequest(http.MethodGet, p.URL, nil)
		if err != nil {
			return nil, nil, fmt.Errorf("input %s: bad endpoint", name)
		}
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
		resp, err := client.Do(req)
		if err != nil {
			return nil, nil, fmt.Errorf("input %s: cannot reach the runner endpoint", name)
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return nil, nil, fmt.Errorf("input %s: endpoint answered %d", name, resp.StatusCode)
		}
		return resp.Body, func() { resp.Body.Close() }, nil
	}
	return nil, nil, fmt.Errorf("input %s: unknown transport %q", name, p.Transport)
}

// output is one output stream. A nil *output is a port that is not enabled:
// writing to it is a programming error, closing it does nothing.
type output struct {
	name string
	w    *bufio.Writer
	done func() error // ends the stream and reports how it went
}

func openOutput(client *http.Client, cfg *config, name string) (*output, error) {
	p := cfg.Outputs[name]
	switch {
	case !p.Enabled:
		return nil, nil // a disabled port must not be used
	case p.Transport == "stdout":
		return &output{name: name, w: bufio.NewWriter(os.Stdout), done: func() error { return nil }}, nil
	case p.Transport == "http":
		// The POST body IS the stream: write into a pipe, the request reads from it.
		body, w := io.Pipe()
		req, err := http.NewRequest(http.MethodPost, p.URL, body)
		if err != nil {
			return nil, fmt.Errorf("output %s: bad endpoint", name)
		}
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
		req.Header.Set("Content-Type", p.MediaType)
		result := make(chan error, 1)
		go func() {
			resp, err := client.Do(req)
			if err != nil {
				body.CloseWithError(err) // unblock the writer
				result <- fmt.Errorf("output %s: cannot reach the runner endpoint", name)
				return
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				body.CloseWithError(io.ErrClosedPipe)
				result <- fmt.Errorf("output %s: endpoint answered %d", name, resp.StatusCode)
				return
			}
			result <- nil
		}()
		return &output{name: name, w: bufio.NewWriter(w), done: func() error {
			w.Close()
			return <-result
		}}, nil
	}
	return nil, fmt.Errorf("output %s: unknown transport %q", name, p.Transport)
}

func (o *output) writeLine(line []byte) error {
	if o == nil {
		return errors.New("write to an output that is not enabled")
	}
	o.w.Write(line)
	o.w.WriteByte('\n')
	// Flush per record: this is a streaming pipe, and the runner applies
	// backpressure simply by not reading.
	if err := o.w.Flush(); err != nil {
		return fmt.Errorf("output %s: %w", o.name, err)
	}
	return nil
}

func (o *output) close() error {
	if o == nil {
		return nil
	}
	if err := o.w.Flush(); err != nil {
		o.done()
		return fmt.Errorf("output %s: %w", o.name, err)
	}
	return o.done()
}
