package openflange_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	openflange "github.com/openflange/openflange-go"
	"github.com/openflange/openflange-go/httpserver"
	"github.com/openflange/openflange-go/manifest"
	"github.com/openflange/openflange-go/resolve"
)

// benchHTTP runs benchRecords records per iteration through a full HTTP Pipe
// Protocol round trip over loopback TCP: client adapter → session → input
// POST → served pipe → output GET → client. Each iteration opens a new
// session (definition, session, two streams, status).
func benchHTTP(b *testing.B, target string, params map[string]any, disabled ...string) {
	b.Helper()
	server := openflange.New()
	srv := httpserver.New(httpserver.Config{Registry: server.Registry, Resolver: server.Resolver, EvalExpr: openflange.EvalExpr})
	info, err := srv.Add(context.Background(), target)
	if err != nil {
		b.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer func() {
		ts.CloseClientConnections()
		ts.Close()
		srv.Close()
	}()
	host := strings.TrimPrefix(ts.URL, "http://")
	client := openflange.New()
	client.Resolver = &resolve.Resolver{Registry: client.Registry, Root: b.TempDir(), AllowNetwork: true}
	plan, err := client.Compile(context.Background(), ts.URL+"/pipes/"+info.ID, openflange.CompileOptions{Params: params, DisabledOutputs: disabled,
		Grants: manifest.Permissions{Network: []string{host}, RemoteData: []string{"127.0.0.1"}}})
	if err != nil {
		b.Fatal(err)
	}
	benchPlan(b, client, plan)
}

// Remote passthrough: the cost of the protocol itself (NDJSON encode and
// decode on both sides, two HTTP streams).
func BenchmarkHTTPRoundTripPassthrough(b *testing.B) {
	benchHTTP(b, "std:skip", map[string]any{"count": int64(0)})
}

// Remote Starlark filter: a typical small remote pipe.
func BenchmarkHTTPRoundTripFilter(b *testing.B) {
	benchHTTP(b, "std:filter", map[string]any{"expr": `item["age"] >= 21`}, "rejected")
}
