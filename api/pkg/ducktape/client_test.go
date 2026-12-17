package ducktape

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

type stopError struct{}

func (stopError) Error() string { return "stop" }

func newTestServer(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	server := httptest.NewServer(h2c.NewHandler(handler, &http2.Server{}))
	t.Cleanup(server.Close)
	return server
}

// readAllHandler reads the whole body before answering, like a successful append.
func readAllHandler(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	_ = json.NewEncoder(w).Encode(AppendResponse{RowsAppended: 1})
}

// earlyErrorHandler answers with a server error without reading the body, like a failed DuckDB connect.
func earlyErrorHandler(w http.ResponseWriter, _ *http.Request) {
	errMsg := "boom"
	_ = json.NewEncoder(w).Encode(AppendResponse{Error: &errMsg})
	w.(http.Flusher).Flush()
}

func marshalRow(r RowMessage) ([]byte, error) { return json.Marshal(r) }

// appendWith runs Append against server. onResponse, if set, runs when Append unmarshals the server's response.
func appendWith(t *testing.T, server *httptest.Server, iterator func(yield func(RowMessageResult) bool), marshalFunc func(RowMessage) ([]byte, error), onResponse func()) (*AppendResponse, error) {
	return NewClient(server.URL).Append(t.Context(), "dsn", "db", "schema", "table", iterator, marshalFunc,
		func(b []byte) (*AppendResponse, error) {
			if onResponse != nil {
				onResponse()
			}
			var resp AppendResponse
			return &resp, json.Unmarshal(b, &resp)
		},
	)
}

func TestAppend(t *testing.T) {
	{
		// An error from the iterator comes back from Append, so callers can match it.
		server := newTestServer(t, readAllHandler)
		_, err := appendWith(t, server, func(yield func(RowMessageResult) bool) {
			if !yield(RowMessageResult{Row: RowMessage{Values: []any{1}}}) {
				return
			}
			yield(RowMessageResult{Err: stopError{}})
		}, marshalRow, nil)
		var stopErr stopError
		if !errors.As(err, &stopErr) {
			t.Fatalf("expected Append to return the iterator's stopError, got %v", err)
		}
	}
	{
		// A marshal error comes back from Append too.
		server := newTestServer(t, readAllHandler)
		_, err := appendWith(t, server, func(yield func(RowMessageResult) bool) {
			yield(RowMessageResult{Row: RowMessage{Values: []any{1}}})
		}, func(RowMessage) ([]byte, error) { return nil, stopError{} }, nil)
		var stopErr stopError
		if !errors.As(err, &stopErr) {
			t.Fatalf("expected Append to return the marshal stopError, got %v", err)
		}
	}
	{
		// When the server answers with an error first, that error wins over an iterator error that comes after it.
		server := newTestServer(t, earlyErrorHandler)
		gotResponse, writerFailed := make(chan struct{}), make(chan struct{})
		resp, err := appendWith(t, server, func(yield func(RowMessageResult) bool) {
			defer close(writerFailed)
			if !yield(RowMessageResult{Row: RowMessage{Values: []any{1}}}) {
				return
			}
			<-gotResponse
			yield(RowMessageResult{Err: stopError{}})
		}, marshalRow, func() {
			// Hold Append here until the writer has recorded the iterator's error, so both errors are present.
			close(gotResponse)
			<-writerFailed
		})
		if err != nil {
			t.Fatalf("expected no client error, got %v", err)
		}
		if resp.Error == nil || *resp.Error != "boom" {
			t.Fatalf("expected the server's error, got %+v", resp)
		}
	}
	{
		// Once the server has answered, the writer stops pulling rows instead of filling its buffer first.
		server := newTestServer(t, earlyErrorHandler)
		var responded atomic.Bool
		var rowsAfterResponse atomic.Int64
		_, err := appendWith(t, server, func(yield func(RowMessageResult) bool) {
			for {
				if responded.Load() {
					rowsAfterResponse.Add(1)
				}
				if !yield(RowMessageResult{Row: RowMessage{Values: []any{1}}}) {
					return
				}
			}
		}, marshalRow, func() { responded.Store(true) })
		if err != nil {
			t.Fatalf("expected no client error, got %v", err)
		}
		// Without the stop, the writer keeps going until its 1 MB buffer flushes: about 95k of these rows.
		if n := rowsAfterResponse.Load(); n > 1000 {
			t.Fatalf("expected the writer to stop soon after the response, but it pulled %d more rows", n)
		}
	}
}

func TestAppendZerobusArrow(t *testing.T) {
	{
		// Chunks go out back to back, with no newline between them, to the arrow route.
		var gotPath, gotTable, gotBody string
		server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path
			gotTable = r.Header.Get(ZerobusTableHeader)
			body, _ := io.ReadAll(r.Body)
			gotBody = string(body)
			_ = json.NewEncoder(w).Encode(AppendResponse{RowsAppended: 3})
		})
		chunks := func(yield func([]byte, error) bool) {
			if !yield([]byte("schema"), nil) {
				return
			}
			yield([]byte("batch"), nil)
		}
		resp, err := NewClient(server.URL).AppendZerobusArrow(t.Context(), ZerobusTarget{Table: "c.s.t"}, chunks, func(b []byte) (*AppendResponse, error) {
			var resp AppendResponse
			return &resp, json.Unmarshal(b, &resp)
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.RowsAppended != 3 {
			t.Fatalf("expected 3 rows appended, got %d", resp.RowsAppended)
		}
		if gotPath != ZerobusAppendArrowRoute {
			t.Fatalf("expected the arrow route, got %q", gotPath)
		}
		if gotTable != "c.s.t" {
			t.Fatalf("expected the table header, got %q", gotTable)
		}
		if gotBody != "schemabatch" {
			t.Fatalf("expected the chunks back to back, got %q", gotBody)
		}
	}
}

func TestAppendArrow(t *testing.T) {
	var gotPath, gotDSN, gotDB, gotSchema, gotTable, gotBody string
	server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotDSN = r.Header.Get(DuckDBConnectionStringHeader)
		gotDB = r.Header.Get(DuckDBDatabaseHeader)
		gotSchema = r.Header.Get(DuckDBSchemaHeader)
		gotTable = r.Header.Get(DuckDBTableHeader)
		body, _ := io.ReadAll(r.Body)
		gotBody = string(body)
		_ = json.NewEncoder(w).Encode(AppendResponse{RowsAppended: 5})
	})

	chunks := func(yield func([]byte, error) bool) {
		if !yield([]byte("schema"), nil) {
			return
		}
		yield([]byte("batch"), nil)
	}

	resp, err := NewClient(server.URL).AppendArrow(t.Context(), "test.db", "db", "main", "items", chunks, func(b []byte) (*AppendResponse, error) {
		var resp AppendResponse
		return &resp, json.Unmarshal(b, &resp)
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.RowsAppended != 5 {
		t.Fatalf("expected 5 rows appended, got %d", resp.RowsAppended)
	}
	if gotPath != AppendArrowRoute {
		t.Fatalf("expected %q, got %q", AppendArrowRoute, gotPath)
	}
	if gotDSN != "test.db" {
		t.Fatalf("expected dsn test.db, got %q", gotDSN)
	}
	if gotDB != "db" {
		t.Fatalf("expected db, got %q", gotDB)
	}
	if gotSchema != "main" {
		t.Fatalf("expected schema main, got %q", gotSchema)
	}
	if gotTable != "items" {
		t.Fatalf("expected table items, got %q", gotTable)
	}
	if gotBody != "schemabatch" {
		t.Fatalf("expected chunks back to back without newlines, got %q", gotBody)
	}
}

func TestCheckZerobus(t *testing.T) {
	{
		// The target goes in headers to the check route, with no body, and a 200 with no error passes.
		var gotPath, gotTable, gotBody string
		server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path
			gotTable = r.Header.Get(ZerobusTableHeader)
			body, _ := io.ReadAll(r.Body)
			gotBody = string(body)
			_, _ = w.Write([]byte("{}"))
		})
		if err := NewClient(server.URL).CheckZerobus(t.Context(), ZerobusTarget{Table: "c.s.t"}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if gotPath != ZerobusCheckRoute {
			t.Fatalf("expected the check route, got %q", gotPath)
		}
		if gotTable != "c.s.t" {
			t.Fatalf("expected the table header, got %q", gotTable)
		}
		if gotBody != "" {
			t.Fatalf("expected no body, got %q", gotBody)
		}
	}
	{
		// The server's error comes back.
		server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(ZerobusCheckResponse{Error: new("permission denied on table c.s.t")})
		})
		err := NewClient(server.URL).CheckZerobus(t.Context(), ZerobusTarget{Table: "c.s.t"})
		if err == nil || !strings.Contains(err.Error(), "permission denied on table c.s.t") {
			t.Fatalf("expected the server's error, got %v", err)
		}
	}
	{
		// A non-JSON failure, such as an older Ducktape without the route, fails with the status.
		server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			http.NotFound(w, r)
		})
		err := NewClient(server.URL).CheckZerobus(t.Context(), ZerobusTarget{Table: "c.s.t"})
		if err == nil || !strings.Contains(err.Error(), "404") {
			t.Fatalf("expected a 404 error, got %v", err)
		}
	}
}

func TestClientWithAuthToken(t *testing.T) {
	{
		var gotHeaders []string
		server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			gotHeaders = append(gotHeaders, r.Header.Get("Authorization"))
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("{}"))
		})

		client := NewClient(server.URL, WithAuthToken("test-token"))

		if err := client.Ping(t.Context(), "dsn"); err != nil {
			t.Fatalf("Ping failed: %v", err)
		}
		if _, err := client.Execute(
			t.Context(),
			ExecuteRequest{},
			"dsn",
			func(r ExecuteRequest) ([]byte, error) { return json.Marshal(r) },
			func(b []byte) (*ExecuteResponse, error) { return &ExecuteResponse{}, nil },
		); err != nil {
			t.Fatalf("Execute failed: %v", err)
		}
		if _, err := client.Query(
			t.Context(),
			QueryRequest{},
			"dsn",
			func(r QueryRequest) ([]byte, error) { return json.Marshal(r) },
			func(b []byte) (*QueryResponse, error) { return &QueryResponse{}, nil },
		); err != nil {
			t.Fatalf("Query failed: %v", err)
		}
		if _, err := client.Append(
			t.Context(),
			"dsn",
			"db",
			"schema",
			"table",
			func(yield func(RowMessageResult) bool) {},
			marshalRow,
			func(b []byte) (*AppendResponse, error) { return &AppendResponse{}, nil },
		); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
		if _, err := client.AppendZerobusArrow(
			t.Context(),
			ZerobusTarget{Table: "c.s.t"},
			func(yield func([]byte, error) bool) {},
			func(b []byte) (*AppendResponse, error) { return &AppendResponse{}, nil },
		); err != nil {
			t.Fatalf("AppendZerobusArrow failed: %v", err)
		}
		if err := client.CheckZerobus(t.Context(), ZerobusTarget{Table: "c.s.t"}); err != nil {
			t.Fatalf("CheckZerobus failed: %v", err)
		}

		if len(gotHeaders) != 6 {
			t.Fatalf("expected 6 requests, got %d", len(gotHeaders))
		}
		for i, h := range gotHeaders {
			if h != "Bearer test-token" {
				t.Fatalf("request %d: expected Authorization='Bearer test-token', got %q", i, h)
			}
		}
	}

	{
		// Without WithAuthToken, Authorization header is omitted.
		var gotAuth string
		server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			w.WriteHeader(http.StatusOK)
		})
		if err := NewClient(server.URL).Ping(t.Context(), "dsn"); err != nil {
			t.Fatalf("Ping failed: %v", err)
		}
		if gotAuth != "" {
			t.Fatalf("expected empty Authorization header, got %q", gotAuth)
		}
	}
}

// An append the server stopped reading keeps its stream window full. However many there are, another append from the
// same client must still get its data through.
func TestAppendArrow_StalledAppendsDontStarveOthers(t *testing.T) {
	const stalled = 8
	release := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(DuckDBTableHeader) == "stalled" {
			<-release
			return
		}
		var resp AppendResponse
		if err := http.NewResponseController(w).SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			msg := err.Error()
			resp.Error = &msg
		} else if _, err := io.Copy(io.Discard, r.Body); err != nil {
			msg := err.Error()
			resp.Error = &msg
		}
		_ = json.NewEncoder(w).Encode(resp)
	})
	// The same windows as the ducktape server: 4 MB per stream and 16 MB per connection.
	server := httptest.NewUnstartedServer(handler)
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Config.HTTP2 = &http.HTTP2Config{
		MaxReceiveBufferPerStream:     4 * RecommendedBufferSize,
		MaxReceiveBufferPerConnection: 16 * RecommendedBufferSize,
	}
	server.Start()
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	client := NewClient(server.URL)
	unmarshal := func(b []byte) (*AppendResponse, error) {
		var resp AppendResponse
		return &resp, json.Unmarshal(b, &resp)
	}

	// Each stalled append sends at least 3 MB, so together they would use up a shared 16 MB connection window.
	var filled sync.WaitGroup
	for range stalled {
		filled.Add(1)
		chunks := func(yield func([]byte, error) bool) {
			for i := 0; ; i++ {
				if i == 4 {
					filled.Done()
				}
				if !yield(make([]byte, RecommendedBufferSize), nil) {
					return
				}
			}
		}
		go func() {
			_, _ = client.AppendArrow(context.Background(), "", "db", "main", "stalled", chunks, unmarshal)
		}()
	}
	sent := make(chan struct{})
	go func() { filled.Wait(); close(sent) }()
	select {
	case <-sent:
	case <-time.After(10 * time.Second):
		t.Fatal("the stalled appends couldn't fill their own stream windows")
	}

	healthy := func(yield func([]byte, error) bool) { yield([]byte("a row"), nil) }
	resp, err := client.AppendArrow(t.Context(), "", "db", "main", "healthy", healthy, unmarshal)
	if err != nil {
		t.Fatalf("healthy append failed: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("healthy append got no data: %s", *resp.Error)
	}
}

// Each append opens a connection of its own, so it must close it however the append ends.
func TestAppendArrow_ClosesItsConnection(t *testing.T) {
	var open atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get(DuckDBTableHeader) {
		case "error":
			w.WriteHeader(http.StatusInternalServerError)
			errMsg := "boom"
			_ = json.NewEncoder(w).Encode(AppendResponse{Error: &errMsg})
		case "slow":
			<-r.Context().Done()
		default:
			readAllHandler(w, r)
		}
	}))
	server.Config.Protocols = new(http.Protocols)
	server.Config.Protocols.SetUnencryptedHTTP2(true)
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			open.Add(1)
		case http.StateClosed, http.StateHijacked:
			open.Add(-1)
		}
	}
	server.Start()
	t.Cleanup(server.Close)

	client := NewClient(server.URL)
	unmarshal := func(b []byte) (*AppendResponse, error) {
		var resp AppendResponse
		return &resp, json.Unmarshal(b, &resp)
	}
	chunks := func(yield func([]byte, error) bool) { yield([]byte("a row"), nil) }

	if _, err := client.AppendArrow(t.Context(), "", "db", "main", "ok", chunks, unmarshal); err != nil {
		t.Fatalf("append failed: %v", err)
	}
	if resp, err := client.AppendArrow(t.Context(), "", "db", "main", "error", chunks, unmarshal); err != nil || resp.Error == nil {
		t.Fatalf("expected the server's error, got %+v, %v", resp, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := client.AppendArrow(ctx, "", "db", "main", "slow", chunks, unmarshal); err == nil {
		t.Fatal("expected the cancelled append to fail")
	}

	deadline := time.Now().Add(5 * time.Second)
	for open.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d connections still open after the appends ended", open.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
