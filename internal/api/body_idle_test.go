package api

import (
	"bytes"
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/http2"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
)

func setBodyIdleTimeout(t *testing.T, timeout time.Duration) {
	t.Helper()
	original := bodyIdleTimeout
	bodyIdleTimeout = timeout
	t.Cleanup(func() { bodyIdleTimeout = original })
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	var logs lockedBuffer
	original := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(original) })
	return &logs
}

// startH2CServer serves HTTP/2 the way cmd does, so SetReadDeadline runs against the same implementation.
func startH2CServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Start()
	t.Cleanup(server.Close)
	return server
}

func h2cTransport() *http2.Transport {
	return &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		},
	}
}

// openAppend is an append whose request body the test controls. The body stays open until the test closes it.
type openAppend struct {
	body        *io.PipeWriter
	cancel      context.CancelFunc
	handlerDone chan struct{}
	response    chan ducktape.AppendResponse
}

func startAppend(t *testing.T, route string, dsn string, database string) openAppend {
	t.Helper()
	mux := http.NewServeMux()
	RegisterApiRoutes(mux)
	handlerDone := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		mux.ServeHTTP(w, r)
	})
	server := startH2CServer(t, handler)

	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+route, pr)
	if err != nil {
		t.Fatalf("failed to build the request: %v", err)
	}
	req.Header.Set(ducktape.DuckDBConnectionStringHeader, dsn)
	req.Header.Set(ducktape.DuckDBDatabaseHeader, database)
	req.Header.Set(ducktape.DuckDBTableHeader, "items")

	response := make(chan ducktape.AppendResponse, 1)
	go func() {
		resp, err := h2cTransport().RoundTrip(req)
		if err != nil {
			return
		}
		defer resp.Body.Close()
		var parsed ducktape.AppendResponse
		if err := json.NewDecoder(resp.Body).Decode(&parsed); err == nil {
			response <- parsed
		}
	}()
	// Registered last so it runs first: server.Close waits for the handler, which a hung append never leaves.
	t.Cleanup(cancel)
	return openAppend{body: pw, cancel: cancel, handlerDone: handlerDone, response: response}
}

func createItems(t *testing.T, dsn string) {
	t.Helper()
	if _, err := Execute(context.Background(), dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`}},
	}); err != nil {
		t.Fatalf("failed to create table: %v", err)
	}
}

func countItems(t *testing.T, dsn string) int64 {
	t.Helper()
	result, err := Query(context.Background(), dsn, ducktape.QueryRequest{Query: "SELECT COUNT(*) AS cnt FROM items"})
	if err != nil {
		t.Fatalf("failed to query: %v", err)
	}
	return result[0]["cnt"].(int64)
}

// assertSilentAppendFails sends prefix, goes silent with the stream still open, and checks the append cleans up.
func assertSilentAppendFails(t *testing.T, route string, prefix []byte) {
	t.Helper()
	setBodyIdleTimeout(t, 300*time.Millisecond)
	logs := captureLogs(t)
	dsn := t.TempDir() + "/silent.db"
	createItems(t, dsn)

	req := startAppend(t, route, dsn, "silent")
	if len(prefix) > 0 {
		if _, err := req.body.Write(prefix); err != nil {
			t.Fatalf("failed to send the prefix: %v", err)
		}
	}

	select {
	case <-req.handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("append still running 5s after the client went silent")
	}
	select {
	case resp := <-req.response:
		if resp.Error == nil || !strings.Contains(*resp.Error, "client sent no data for 300ms") {
			t.Fatalf("expected an idle timeout error, got %+v", resp)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("client got no response")
	}
	if !strings.Contains(logs.String(), "client sent no data for 300ms") {
		t.Fatalf("expected the idle timeout to be logged, got %q", logs.String())
	}
	if n := countItems(t, dsn); n != 0 {
		t.Fatalf("expected 0 committed rows, got %d", n)
	}
	// An append transaction left open would make this conflict.
	if _, err := Execute(context.Background(), dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{{Query: "DROP TABLE items"}},
	}); err != nil {
		t.Fatalf("table still in use after the append returned: %v", err)
	}
}

func TestAppend_SilentBody(t *testing.T) {
	t.Run("before any row", func(t *testing.T) {
		assertSilentAppendFails(t, ducktape.AppendRoute, nil)
	})
	t.Run("between rows", func(t *testing.T) {
		assertSilentAppendFails(t, ducktape.AppendRoute, []byte("{\"rv\":[1,\"a\"]}\n"))
	})
	t.Run("in the middle of a row", func(t *testing.T) {
		assertSilentAppendFails(t, ducktape.AppendRoute, []byte("{\"rv\":[1,\"a\"]}\n{\"rv\":[2,"))
	})
}

func TestAppend_SlowBody(t *testing.T) {
	setBodyIdleTimeout(t, 500*time.Millisecond)
	dsn := t.TempDir() + "/slow.db"
	createItems(t, dsn)

	req := startAppend(t, ducktape.AppendRoute, dsn, "slow")
	// The whole append takes longer than the timeout, but no single pause does.
	for range 8 {
		if _, err := req.body.Write([]byte("{\"rv\":[1,\"a\"]}\n")); err != nil {
			t.Fatalf("failed to send a row: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	req.body.Close()

	resp := <-req.response
	if resp.Error != nil {
		t.Fatalf("expected the slow append to succeed, got %s", *resp.Error)
	}
	if resp.RowsAppended != 8 {
		t.Fatalf("expected 8 rows appended, got %d", resp.RowsAppended)
	}
}

// A slow insert stops reading the body for longer than the timeout. That isn't the client being idle.
func TestIdleTimeoutBody_PauseBetweenReads(t *testing.T) {
	setBodyIdleTimeout(t, 200*time.Millisecond)
	result := make(chan error, 1)
	server := startH2CServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := pumpBody(r)
		buf := make([]byte, 4)
		for range 3 {
			if _, err := io.ReadFull(body, buf); err != nil {
				result <- err
				return
			}
			time.Sleep(600 * time.Millisecond)
		}
		_, err := io.ReadAll(body)
		result <- err
	}))

	req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader(strings.Repeat("x", 64)))
	if err != nil {
		t.Fatalf("failed to build the request: %v", err)
	}
	resp, err := h2cTransport().RoundTrip(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	resp.Body.Close()
	if err := <-result; err != nil {
		t.Fatalf("expected every read to succeed, got %v", err)
	}
}

func TestEnvDurationDefault(t *testing.T) {
	const key = "DUCKTAPE_TEST_ENV_DURATION"
	for value, want := range map[string]time.Duration{
		"":      time.Minute,
		"90s":   90 * time.Second,
		"0":     0,
		"-5s":   time.Minute,
		"300":   time.Minute,
		"never": time.Minute,
	} {
		t.Setenv(key, value)
		if got := envDurationDefault(key, time.Minute); got != want {
			t.Errorf("envDurationDefault with %q = %s, want %s", value, got, want)
		}
	}
}

// pumpBody can only interrupt a read on HTTP/2: net/http's HTTP/1 body blocks Close behind a running Read. Every route
// that pumps its body must turn HTTP/1 away first.
func TestPumpedRoutes_RejectHTTP1(t *testing.T) {
	for _, handler := range []http.HandlerFunc{handleAppend, handleAppendArrow, handleZerobusAppendArrow} {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader("{}"))
		req.ProtoMajor = 1
		req.Proto = "HTTP/1.1"
		w := httptest.NewRecorder()
		handler(w, req)
		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400 for HTTP/1.1, got %d", w.Code)
		}
	}
}
