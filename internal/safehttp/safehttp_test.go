package safehttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/openflange/openflange-go/errs"
)

func TestCheckURL(t *testing.T) {
	for _, ok := range []string{
		"https://example.com/index.json", "https://example.com:8443/x?y=1", "http://localhost:8080/", "http://127.0.0.1/x",
		"http://[::1]:9/", "http://app.localhost/", "https://10.0.0.1/", // https to a private literal passes the URL check; the dial is refused
	} {
		if _, err := CheckURL(ok); err != nil {
			t.Errorf("CheckURL(%q): %v", ok, err)
		}
	}
	for _, bad := range []string{
		"http://example.com/", "http://10.0.0.1/", "http://169.254.169.254/latest/meta-data", "ftp://example.com/x", "file:///etc/passwd",
		"https://user:pw@example.com/", "https://user@example.com/", "example.com/x", "", "https://", "://nope", "gopher://localhost/",
		"http://localhost.example.com/", "http://127.0.0.1.example.com/",
	} {
		_, err := CheckURL(bad)
		if errs.CodeOf(err) != errs.Permission {
			t.Errorf("CheckURL(%q) = %v, want E_PERMISSION", bad, err)
		}
	}
}

func TestIsLoopbackHost(t *testing.T) {
	for h, want := range map[string]bool{
		"localhost": true, "LOCALHOST": true, "localhost.": true, "a.localhost": true, "127.0.0.1": true, "127.8.9.10": true,
		"::1": true, "[::1]": true, "::ffff:127.0.0.1": true,
		"example.com": false, "10.0.0.1": false, "0.0.0.0": false, "localhost.evil.com": false, "notlocalhost": false, "": false, "192.168.0.1": false,
	} {
		if got := IsLoopbackHost(h); got != want {
			t.Errorf("IsLoopbackHost(%q) = %v", h, got)
		}
	}
}

func TestPublicAddr(t *testing.T) {
	for a, want := range map[string]bool{
		"8.8.8.8": true, "1.1.1.1": true, "2606:4700:4700::1111": true,
		"127.0.0.1": false, "10.1.2.3": false, "172.16.0.1": false, "172.31.255.255": false, "192.168.1.1": false,
		"169.254.169.254": false, "100.64.0.1": false, "0.0.0.0": false, "0.1.2.3": false, "224.0.0.1": false, "255.255.255.255": false,
		"240.0.0.1": false, "192.0.2.1": false, "198.18.0.1": false, "::1": false, "::": false, "fe80::1": false, "fc00::1": false,
		"fd12:3456::1": false, "ff02::1": false, "::ffff:10.0.0.1": false, "::ffff:127.0.0.1": false, "64:ff9b::a00:1": false, "2001:db8::1": false,
	} {
		if got := publicAddr(netip.MustParseAddr(a)); got != want {
			t.Errorf("publicAddr(%s) = %v", a, got)
		}
	}
}

func TestHostPort(t *testing.T) {
	for raw, want := range map[string]string{
		"https://API.Example.com/x": "api.example.com:443", "http://localhost/": "localhost:80", "https://example.com:8443/": "example.com:8443",
	} {
		u, _ := url.Parse(raw)
		if got := HostPort(u); got != want {
			t.Errorf("HostPort(%s) = %s", raw, got)
		}
	}
}

func TestGetLoopback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			if r.Header.Get("X-Test") != "1" {
				t.Errorf("header not forwarded")
			}
			w.Write([]byte("hello"))
		case "/big":
			w.Write([]byte(strings.Repeat("x", 2000)))
		case "/exact":
			w.Write([]byte(strings.Repeat("x", 100)))
		case "/slow":
			select {
			case <-time.After(5 * time.Second):
			case <-r.Context().Done():
			}
		default:
			http.Error(w, "nope", http.StatusNotFound)
		}
	}))
	defer srv.Close()
	c := New(Options{MaxBytes: 100, Timeout: 300 * time.Millisecond})
	ctx := context.Background()

	body, resp, err := c.Get(ctx, srv.URL+"/ok", http.Header{"X-Test": {"1"}})
	if err != nil || string(body) != "hello" || resp.StatusCode != 200 {
		t.Fatalf("Get ok: %q %v", body, err)
	}
	if body, _, err := c.Get(ctx, srv.URL+"/exact", nil); err != nil || len(body) != 100 {
		t.Errorf("a body of exactly MaxBytes must pass: %d %v", len(body), err)
	}
	if _, _, err := c.Get(ctx, srv.URL+"/big", nil); errs.CodeOf(err) != errs.Resource {
		t.Errorf("oversized body: %v", err)
	}
	if _, resp, err := c.Get(ctx, srv.URL+"/missing", nil); errs.CodeOf(err) != errs.Runtime || resp == nil || resp.StatusCode != 404 {
		t.Errorf("404: %v", err)
	}
	start := time.Now()
	if _, _, err := c.Get(ctx, srv.URL+"/slow", nil); errs.CodeOf(err) != errs.Timeout {
		t.Errorf("timeout: %v", err)
	}
	if time.Since(start) > 3*time.Second {
		t.Errorf("timeout was not enforced: %s", time.Since(start))
	}
	cctx, cancel := context.WithCancel(ctx)
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	if _, _, err := New(Options{}).Get(cctx, srv.URL+"/slow", nil); !errors.Is(err, context.Canceled) {
		t.Errorf("cancel: %v", err)
	}
	if _, _, err := c.Get(ctx, "http://exa mple.com/", nil); errs.CodeOf(err) != errs.Permission {
		t.Errorf("unparsable URL: %v", err)
	}
}

// Requests to non-public literals are refused at dial time, before any
// packet leaves the machine.
func TestPrivateAddressesRefused(t *testing.T) {
	c := New(Options{Timeout: 2 * time.Second})
	for _, u := range []string{
		"https://10.0.0.1/", "https://192.168.1.1/x", "https://172.16.5.5/", "https://169.254.169.254/latest/meta-data/",
		"https://100.64.0.1/", "https://0.0.0.0/", "https://[fd00::1]/", "https://[fe80::1]/", "https://[::ffff:10.0.0.1]/", "https://224.0.0.1/",
	} {
		_, _, err := c.Get(context.Background(), u, nil)
		e := errs.As(err, "")
		if e == nil || e.Code != errs.Permission || !strings.Contains(e.Message, "refusing to dial") {
			t.Errorf("%s: %v", u, err)
		}
	}
	for _, u := range []string{"http://10.0.0.1/", "http://169.254.169.254/", "http://example.com/", "file:///etc/passwd"} {
		if _, _, err := c.Get(context.Background(), u, nil); errs.CodeOf(err) != errs.Permission {
			t.Errorf("%s: %v", u, err)
		}
	}
}

func TestRedirects(t *testing.T) {
	var other *httptest.Server
	other = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("auth=" + r.Header.Get("Authorization")))
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same":
			http.Redirect(w, r, "/final", http.StatusFound)
		case "/final":
			w.Write([]byte("final auth=" + r.Header.Get("Authorization")))
		case "/private":
			http.Redirect(w, r, "http://10.0.0.1/secret", http.StatusFound)
		case "/metadata":
			http.Redirect(w, r, "http://169.254.169.254/latest/", http.StatusFound)
		case "/public":
			http.Redirect(w, r, "https://example.com/", http.StatusFound)
		case "/file":
			http.Redirect(w, r, "file:///etc/passwd", http.StatusFound)
		case "/other":
			http.Redirect(w, r, other.URL+"/x", http.StatusFound)
		case "/loop":
			http.Redirect(w, r, "/loop", http.StatusFound)
		}
	}))
	defer srv.Close()
	ctx := context.Background()
	c := New(Options{Timeout: 3 * time.Second})

	body, _, err := c.Get(ctx, srv.URL+"/same", http.Header{"Authorization": {"Bearer t"}})
	if err != nil || string(body) != "final auth=Bearer t" {
		t.Errorf("same-host redirect: %q %v", body, err)
	}
	for _, path := range []string{"/private", "/metadata", "/public", "/file", "/loop"} {
		_, _, err := c.Get(ctx, srv.URL+path, nil)
		if errs.CodeOf(err) != errs.Permission {
			t.Errorf("%s: want E_PERMISSION, got %v", path, err)
		}
	}
	body, _, err = c.Get(ctx, srv.URL+"/other", http.Header{"Authorization": {"Bearer t"}})
	if err != nil || string(body) != "auth=" {
		t.Errorf("credentials must not follow a redirect to another host: %q %v", body, err)
	}
}

func TestAllowHost(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("other")) }))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hop" {
			http.Redirect(w, r, other.URL, http.StatusFound)
			return
		}
		w.Write([]byte("ok"))
	}))
	defer srv.Close()
	su, _ := url.Parse(srv.URL)
	ou, _ := url.Parse(other.URL)
	var asked []string
	only := New(Options{AllowHost: func(hp string) bool { asked = append(asked, hp); return hp == su.Host }})
	if body, _, err := only.Get(context.Background(), srv.URL+"/", nil); err != nil || string(body) != "ok" {
		t.Fatalf("granted host: %q %v", body, err)
	}
	_, _, err := only.Get(context.Background(), srv.URL+"/hop", nil)
	if errs.CodeOf(err) != errs.Permission {
		t.Errorf("redirect to an ungranted host: %v", err)
	}
	_, _, err = only.Get(context.Background(), other.URL, nil)
	e := errs.As(err, "")
	if e == nil || e.Code != errs.Permission || !strings.Contains(e.Hint, "--grant network="+ou.Host) {
		t.Errorf("ungranted host: %+v", e)
	}
	if len(asked) == 0 || asked[0] != su.Host {
		t.Errorf("AllowHost saw %v", asked)
	}
	both := New(Options{AllowHost: func(hp string) bool { return hp == su.Host || hp == ou.Host }})
	if body, _, err := both.Get(context.Background(), srv.URL+"/hop", nil); err != nil || string(body) != "other" {
		t.Errorf("redirect to a granted host: %q %v", body, err)
	}
}

func TestDoValidatesURL(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "http://example.com/", nil)
	if _, err := New(Options{}).Do(req); errs.CodeOf(err) != errs.Permission {
		t.Errorf("Do must apply CheckURL: %v", err)
	}
}
