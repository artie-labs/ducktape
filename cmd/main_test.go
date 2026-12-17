package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"golang.org/x/net/http2"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/api"
)

func apiRoutes() http.Handler {
	mux := http.NewServeMux()
	api.RegisterApiRoutes(mux)
	api.RegisterHealthCheckRoutes(mux)
	return mux
}

// startServer serves handler as main does.
func startServer(t *testing.T, handler http.Handler) (*http.Server, *runningRequests, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	requests := &runningRequests{}
	server := newServer(listener.Addr().String(), handler, requests)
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
	go postHTTP2(t, addr, "/")
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := shutdownServer(ctx, server, requests); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the shutdown deadline to pass, got %v", err)
	}
}

// Once the wait starts, a new request is refused instead of left to be cut off when the process exits. By then net/http
// has closed its own connections, so in practice this only reaches connections h2c took over.
func TestShutdown_RefusesNewRequests(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	_, requests, addr := startServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			started <- struct{}{}
			<-release
		}
	}))
	go postHTTP2(t, addr, "/slow")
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

	if status := postHTTP2(t, addr, "/new"); status != http.StatusServiceUnavailable {
		t.Errorf("expected a new request to get 503 during shutdown, got %d", status)
	}
	close(release)
	if err := <-waited; err != nil {
		t.Fatalf("wait failed: %v", err)
	}
}

func postHTTP2(t *testing.T, addr string, path string) int {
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

// A client that started in HTTP/2 is told to stop using the connection when shutdown starts, so its next request goes
// to a new connection (in production, another pod) instead of being refused on this one.
func TestShutdown_SendsGoAway(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	server, requests, addr := startServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			started <- struct{}{}
			<-release
		}
	}))
	go postHTTP2(t, addr, "/slow")
	<-started
	go shutdownServer(context.Background(), server, requests)
	defer close(release)

	deadline := time.Now().Add(5 * time.Second)
	for {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/new", nil)
		if err != nil {
			t.Fatalf("failed to build the request: %v", err)
		}
		resp, err := sharedTransport.RoundTrip(req)
		if err != nil {
			return // The client dialled a new connection, which the closed listener refused.
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusServiceUnavailable {
			t.Fatal("request refused on the old connection during shutdown")
		}
		if time.Now().After(deadline) {
			t.Fatal("client still using the old connection 5s into shutdown")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Clients can still start in HTTP/1.1 and upgrade with "Upgrade: h2c".
func TestServer_H2CUpgrade(t *testing.T) {
	_, _, addr := startServer(t, apiRoutes())
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	request := "GET /health HTTP/1.1\r\nHost: ducktape\r\nConnection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\nHTTP2-Settings: AAMAAABkAAQAAP__\r\n\r\n"
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatalf("failed to send the request: %v", err)
	}
	status, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatalf("failed to read the response: %v", err)
	}
	if !strings.HasPrefix(status, "HTTP/1.1 101") {
		t.Fatalf("expected 101 Switching Protocols, got %q", status)
	}
}

func TestServer_HTTP1HealthCheck(t *testing.T) {
	_, _, addr := startServer(t, apiRoutes())
	resp, err := http.Get("http://" + addr + "/health")
	if err != nil {
		t.Fatalf("health check failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.ProtoMajor != 1 {
		t.Fatalf("expected a 200 over HTTP/1.1, got %d over %s", resp.StatusCode, resp.Proto)
	}
}

// net/http documents a lower limit for these windows than it enforces, so check what the server really advertises.
func TestServer_HTTP2Settings(t *testing.T) {
	_, _, addr := startServer(t, apiRoutes())
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, http2.ClientPreface); err != nil {
		t.Fatalf("failed to send the preface: %v", err)
	}
	framer := http2.NewFramer(conn, conn)
	if err := framer.WriteSettings(); err != nil {
		t.Fatalf("failed to send settings: %v", err)
	}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))

	settings := map[http2.SettingID]uint32{}
	const initialConnectionWindow = 65_535
	var window uint32
	for window == 0 {
		frame, err := framer.ReadFrame()
		if err != nil {
			t.Fatalf("failed to read a frame: %v", err)
		}
		switch frame := frame.(type) {
		case *http2.SettingsFrame:
			frame.ForeachSetting(func(s http2.Setting) error {
				settings[s.ID] = s.Val
				return nil
			})
		case *http2.WindowUpdateFrame:
			window = initialConnectionWindow + frame.Increment
		}
	}
	if got := settings[http2.SettingInitialWindowSize]; got != streamWindow {
		t.Errorf("stream window = %d, want %d", got, streamWindow)
	}
	if got := settings[http2.SettingMaxFrameSize]; got != ducktape.RecommendedBufferSize {
		t.Errorf("max frame size = %d, want %d", got, ducktape.RecommendedBufferSize)
	}
	if window != connectionWindow {
		t.Errorf("connection window = %d, want %d", window, connectionWindow)
	}
}

// h2c takes upgraded connections over from the server, so shutdown has to wait for their requests itself.
func TestShutdown_WaitsForUpgradedConnection(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{})
	server, requests, addr := startServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	}))
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("failed to connect: %v", err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	request := "GET /slow HTTP/1.1\r\nHost: ducktape\r\nConnection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\nHTTP2-Settings: AAMAAABkAAQAAP__\r\n\r\n"
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatalf("failed to send the request: %v", err)
	}
	if status, err := bufio.NewReader(conn).ReadString('\n'); err != nil || !strings.HasPrefix(status, "HTTP/1.1 101") {
		t.Fatalf("expected 101 Switching Protocols, got %q, %v", status, err)
	}
	<-started

	shutdown := make(chan error, 1)
	go func() { shutdown <- shutdownServer(context.Background(), server, requests) }()
	select {
	case err := <-shutdown:
		close(release)
		t.Fatalf("shutdown returned (%v) with a request still running on an upgraded connection", err)
	case <-time.After(500 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-shutdown:
		if err != nil {
			t.Fatalf("shutdown failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown still waiting 5s after the request finished")
	}
}
