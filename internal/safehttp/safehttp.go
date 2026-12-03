// Package safehttp performs bounded, SSRF-safe HTTP fetches for untrusted
// URLs (registry indexes, remote pipe definitions, std:http-source):
//
//   - HTTPS only; plain HTTP is allowed for loopback hosts only.
//   - The address actually dialled is checked (after DNS resolution, so DNS
//     rebinding does not help): requests to public hosts can never reach
//     loopback, private, link-local, CGNAT, multicast or unspecified addresses,
//     and requests to loopback hosts can only reach loopback.
//   - Redirects are limited, re-validated per hop, and may not downgrade to
//     HTTP or cross from a public host to a loopback one.
//   - Time and response size are bounded. No proxy from the environment, no
//     cookies, no credentials unless the caller sets a header explicitly.
package safehttp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"

	"github.com/openflange/openflange-go/errs"
)

// Defaults.
const (
	DefaultTimeout  = 30 * time.Second
	DefaultMaxBytes = 16 << 20
	maxRedirects    = 5
)

// IsLoopbackHost reports whether a URL host is a loopback name or literal.
func IsLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip, err := netip.ParseAddr(strings.Trim(h, "[]")); err == nil {
		return ip.Unmap().IsLoopback()
	}
	return false
}

// publicAddr reports whether ip is a globally routable unicast address.
func publicAddr(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsValid() || ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() || ip.IsUnspecified() || ip.IsInterfaceLocalMulticast() {
		return false
	}
	for _, p := range blocked {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}

var blocked = func() []netip.Prefix {
	var out []netip.Prefix
	for _, s := range []string{
		"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "198.18.0.0/15", "198.51.100.0/24",
		"203.0.113.0/24", "240.0.0.0/4", "255.255.255.255/32", "64:ff9b::/96", "64:ff9b:1::/48", "100::/64",
		"2001:db8::/32", "fc00::/7", "fe80::/10", "fec0::/10",
	} {
		out = append(out, netip.MustParsePrefix(s))
	}
	return out
}()

// CheckURL validates scheme, host and the absence of embedded credentials.
// It returns E_PERMISSION-coded errors suitable for users.
func CheckURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return nil, errs.New(errs.Permission, "invalid URL %q", raw)
	}
	if u.User != nil {
		return nil, errs.New(errs.Permission, "URLs must not contain credentials")
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !IsLoopbackHost(u.Hostname()) {
			return nil, errs.New(errs.Permission, "plain HTTP is only allowed for loopback hosts; use https:// for %s", u.Hostname())
		}
	default:
		return nil, errs.New(errs.Permission, "unsupported URL scheme %q (https only)", u.Scheme)
	}
	return u, nil
}

// Options tunes a Client.
type Options struct {
	Timeout  time.Duration // whole request including body (default 30 s); <0 disables (streaming)
	MaxBytes int64         // response body limit for Get (default 16 MiB)
	// AllowHost, when set, must approve every host:port contacted (initial
	// request and redirects). Used to enforce network grants.
	AllowHost func(hostport string) bool
	// HeaderTimeout bounds the wait for response headers once the request
	// has been written (default 30 s); <0 disables it, for streaming
	// requests whose response only arrives when a long body has ended.
	HeaderTimeout time.Duration
	// NoRedirects makes every redirect an error (requests that carry
	// credentials or a streaming body).
	NoRedirects bool
}

// Client is an SSRF-safe HTTP client.
type Client struct {
	o        Options
	public   *http.Client
	loopback *http.Client
}

// New creates a Client.
func New(o Options) *Client {
	if o.Timeout == 0 {
		o.Timeout = DefaultTimeout
	}
	if o.MaxBytes <= 0 {
		o.MaxBytes = DefaultMaxBytes
	}
	c := &Client{o: o}
	mk := func(loopback bool) *http.Client {
		d := &net.Dialer{Timeout: 10 * time.Second, Control: func(network, address string, _ syscall.RawConn) error {
			ap, err := netip.ParseAddrPort(address)
			if err != nil {
				return fmt.Errorf("refusing to dial %q", address)
			}
			if loopback {
				if !ap.Addr().Unmap().IsLoopback() {
					return fmt.Errorf("refusing to dial non-loopback address %s for a loopback URL", ap.Addr())
				}
				return nil
			}
			if !publicAddr(ap.Addr()) {
				return fmt.Errorf("refusing to dial non-public address %s (SSRF protection)", ap.Addr())
			}
			return nil
		}}
		headerTimeout := o.HeaderTimeout
		if headerTimeout == 0 {
			headerTimeout = 30 * time.Second
		} else if headerTimeout < 0 {
			headerTimeout = 0
		}
		tr := &http.Transport{Proxy: nil, DialContext: d.DialContext, TLSHandshakeTimeout: 10 * time.Second,
			ResponseHeaderTimeout: headerTimeout, MaxIdleConns: 4, IdleConnTimeout: 30 * time.Second, ForceAttemptHTTP2: true}
		hc := &http.Client{Transport: tr}
		if o.Timeout > 0 {
			hc.Timeout = o.Timeout
		}
		hc.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			if o.NoRedirects {
				return errors.New("redirect refused: this request does not follow redirects")
			}
			if len(via) >= maxRedirects {
				return errors.New("too many redirects")
			}
			if _, err := CheckURL(req.URL.String()); err != nil {
				return errors.New("redirect to a disallowed URL")
			}
			if IsLoopbackHost(req.URL.Hostname()) != loopback {
				return errors.New("redirect between public and loopback hosts is not allowed")
			}
			if via[0].URL.Scheme == "https" && req.URL.Scheme != "https" {
				return errors.New("redirect from https to http is not allowed")
			}
			if o.AllowHost != nil && !o.AllowHost(hostPort(req.URL)) {
				return fmt.Errorf("redirect to %s is not covered by the granted network destinations", hostPort(req.URL))
			}
			if req.URL.Host != via[0].URL.Host {
				req.Header.Del("Authorization")
			}
			return nil
		}
		return hc
	}
	c.public, c.loopback = mk(false), mk(true)
	return c
}

func hostPort(u *url.URL) string {
	if u.Port() != "" {
		return strings.ToLower(u.Host)
	}
	if u.Scheme == "https" {
		return strings.ToLower(u.Hostname()) + ":443"
	}
	return strings.ToLower(u.Hostname()) + ":80"
}

// HostPort returns host:port of a URL with the scheme's default port.
func HostPort(u *url.URL) string { return hostPort(u) }

// Do validates the request URL and performs the request. The caller must
// close the response body. Errors carry code E_PERMISSION (policy) or
// E_RUNTIME (transport).
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	u, err := CheckURL(req.URL.String())
	if err != nil {
		return nil, err
	}
	if c.o.AllowHost != nil && !c.o.AllowHost(hostPort(u)) {
		return nil, errs.New(errs.Permission, "network destination %s is not granted", hostPort(u)).
			WithHint("grant it with `--grant network=%s`", hostPort(u))
	}
	hc := c.public
	if IsLoopbackHost(u.Hostname()) {
		hc = c.loopback
	}
	resp, err := hc.Do(req)
	if err != nil {
		var ue *url.Error
		msg := err.Error()
		if errors.As(err, &ue) {
			msg = ue.Err.Error()
			if ue.Timeout() {
				return nil, errs.New(errs.Timeout, "request to %s timed out", u.Host)
			}
		}
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		code := errs.Runtime
		if strings.Contains(msg, "refusing to dial") || strings.Contains(msg, "redirect") {
			code = errs.Permission
		}
		return nil, errs.New(code, "request to %s failed: %s", u.Host, msg)
	}
	return resp, nil
}

// CloseIdleConnections closes connections that are kept alive but unused.
func (c *Client) CloseIdleConnections() {
	c.public.CloseIdleConnections()
	c.loopback.CloseIdleConnections()
}

// Get fetches a URL fully into memory, bounded by Options.MaxBytes. Non-2xx
// statuses are errors.
func (c *Client) Get(ctx context.Context, rawURL string, header http.Header) ([]byte, *http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, nil, errs.New(errs.Permission, "invalid URL %q", rawURL)
	}
	for k, v := range header {
		req.Header[k] = v
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, resp, errs.New(errs.Runtime, "GET %s returned HTTP %d", req.URL.Redacted(), resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, c.o.MaxBytes+1))
	if err != nil {
		return nil, resp, errs.New(errs.Runtime, "reading %s failed: %v", req.URL.Host, err)
	}
	if int64(len(body)) > c.o.MaxBytes {
		return nil, resp, errs.New(errs.Resource, "response from %s exceeds %d bytes", req.URL.Host, c.o.MaxBytes)
	}
	return body, resp, nil
}
