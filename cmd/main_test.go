package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/api"
)

func apiRoutes() http.Handler {
	mux := http.NewServeMux()
	api.RegisterApiRoutes(mux)
	api.RegisterHealthCheckRoutes(mux)
	return mux
}

// startServer serves handler over h2c, as main does.
func startServer(t *testing.T, handler http.Handler) (*http.Server, *runningRequests, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	requests := &runningRequests{}
	server := &http.Server{Handler: h2c.NewHandler(requests.track(handler), &http2.Server{})}
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("server stopped: %v", err)
		}
	}()
	t.Cleanup(func() { server.Close() })
	return server, requests, listener.Addr().String()
}

func TestShutdown_WaitsForAppend(t *testing.T) {
	server, requests, addr := startServer(t, apiRoutes())
	dsn := t.TempDir() + "/shutdown.db"
	if _, err := api.Execute(context.Background(), dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{{Query: "CREATE TABLE items (id BIGINT)"}},
	}); err != nil {
		t.Fatalf("failed to create table: %v", err)
	}

	mostRowsSent := make(chan struct{})
	finish := make(chan struct{})
	rows := func(yield func(ducktape.RowMessageResult) bool) {
		// Larger than the client's 1 MB buffer, so the request starts before the rows end.
		for id := range 200_000 {
			if !yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: []any{id}}}) {
				return
			}
		}
		close(mostRowsSent)
		<-finish
		yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: []any{200_000}}})
	}

	type result struct {
		resp *ducktape.AppendResponse
		err  error
	}
	appended := make(chan result, 1)
	go func() {
		resp, err := ducktape.NewClient("http://"+addr).Append(context.Background(), dsn, "shutdown", "main", "items", rows,
			func(r ducktape.RowMessage) ([]byte, error) { return json.Marshal(r) },
			func(b []byte) (*ducktape.AppendResponse, error) {
				var r ducktape.AppendResponse
				return &r, json.Unmarshal(b, &r)
			},
		)
		appended <- result{resp, err}
	}()
	<-mostRowsSent

	shutdown := make(chan error, 1)
	go func() { shutdown <- shutdownServer(context.Background(), server, requests) }()
	select {
	case err := <-shutdown:
		close(finish)
		t.Fatalf("shutdown returned (%v) with an append still running", err)
	case <-time.After(time.Second):
	}
	if conn, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		conn.Close()
		t.Error("server still accepts connections during shutdown")
	}

	close(finish)
	got := <-appended
	if got.err != nil {
		t.Fatalf("append failed during shutdown: %v", got.err)
	}
	if got.resp.Error != nil || got.resp.RowsAppended != 200_001 {
		t.Fatalf("expected 200001 rows appended, got %+v", got.resp)
	}
	select {
	case err := <-shutdown:
		if err != nil {
			t.Fatalf("shutdown failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown still waiting 5s after the append finished")
	}
}

func TestShutdown_GivesUpAtDeadline(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	started := make(chan struct{})
	server, requests, addr := startServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	}))
	go h2cPost(t, addr, "/")
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := shutdownServer(ctx, server, requests); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the shutdown deadline to pass, got %v", err)
	}
}

// Once shutdown has started, a request on a connection the server already had is refused instead of left to be cut
// off when the process exits.
func TestShutdown_RefusesNewRequests(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	_, requests, addr := startServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			started <- struct{}{}
			<-release
		}
	}))
	go h2cPost(t, addr, "/slow")
	<-started

	waited := make(chan error, 1)
	go func() { waited <- requests.wait(context.Background()) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		requests.mu.Lock()
		stopping := requests.stopping
		requests.mu.Unlock()
		if stopping {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wait didn't start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if status := h2cPost(t, addr, "/new"); status != http.StatusServiceUnavailable {
		t.Errorf("expected a new request to get 503 during shutdown, got %d", status)
	}
	close(release)
	if err := <-waited; err != nil {
		t.Fatalf("wait failed: %v", err)
	}
}

func h2cPost(t *testing.T, addr string, path string) int {
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+path, nil)
	if err != nil {
		t.Errorf("failed to build the request: %v", err)
		return 0
	}
	resp, err := sharedTransport.RoundTrip(req)
	if err != nil {
		return 0
	}
	resp.Body.Close()
	return resp.StatusCode
}

// One connection for every request in a test, like an old client that shares its connection.
var sharedTransport = &http2.Transport{
	AllowHTTP: true,
	DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	},
}
