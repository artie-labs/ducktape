//go:build duckdb_arrow

package api

import (
	"bytes"
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/auth"
	"github.com/artie-labs/ducktape/internal/utils"
)

// newArrowTable creates a DuckDB file in a temp dir holding table t with the given columns, and returns its DSN and
// database name.
func newArrowTable(t *testing.T, columns string) (string, string) {
	t.Helper()
	dsn := filepath.Join(t.TempDir(), "arrow.db")
	if _, err := Execute(t.Context(), dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{{Query: "CREATE TABLE t (" + columns + ")"}},
	}); err != nil {
		t.Fatalf("failed to create the table: %v", err)
	}
	return dsn, "arrow"
}

// encodeIPC returns an IPC stream holding schema and records.
func encodeIPC(t *testing.T, schema *arrow.Schema, records ...arrow.RecordBatch) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	for _, record := range records {
		if err := writer.Write(record); err != nil {
			t.Fatalf("failed to write the record: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close the writer: %v", err)
	}
	return buf.Bytes()
}

// idRecords returns count record batches of rowsPerBatch rows with an int64 id and a text column of textSize bytes.
func idRecords(t *testing.T, count, rowsPerBatch, textSize int) (*arrow.Schema, []arrow.RecordBatch) {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "body", Type: arrow.BinaryTypes.String},
	}, nil)
	text := strings.Repeat("x", textSize)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	var records []arrow.RecordBatch
	var id int64
	for range count {
		for range rowsPerBatch {
			builder.Field(0).(*array.Int64Builder).Append(id)
			builder.Field(1).(*array.StringBuilder).Append(text)
			id++
		}
		record := builder.NewRecordBatch()
		t.Cleanup(record.Release)
		records = append(records, record)
	}
	return schema, records
}

func countRows(t *testing.T, dsn string) int64 {
	t.Helper()
	rows, err := Query(t.Context(), dsn, ducktape.QueryRequest{Query: "SELECT count(*) AS n FROM t"})
	if err != nil {
		t.Fatalf("failed to count rows: %v", err)
	}
	return rows[0]["n"].(int64)
}

func TestCheckArrowSchema(t *testing.T) {
	columns := []utils.ColumnMetadata{{Name: "id", Type: "BIGINT"}, {Name: "Name", Type: "VARCHAR"}}
	{
		// Names match case-insensitively.
		schema := arrow.NewSchema([]arrow.Field{{Name: "ID", Type: arrow.PrimitiveTypes.Int64}, {Name: "name", Type: arrow.BinaryTypes.String}}, nil)
		if err := checkArrowSchema(schema, columns); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	{
		schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
		err := checkArrowSchema(schema, columns)
		if err == nil || !strings.Contains(err.Error(), "1 fields but the table has 2 columns") {
			t.Fatalf("expected a field count error, got %v", err)
		}
	}
	{
		// Same names in another order.
		schema := arrow.NewSchema([]arrow.Field{{Name: "name", Type: arrow.BinaryTypes.String}, {Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
		err := checkArrowSchema(schema, columns)
		if err == nil || !strings.Contains(err.Error(), `field 0 is "name" but column 0 is "id"`) {
			t.Fatalf("expected a field name error, got %v", err)
		}
	}
}

func TestQuoteIdentifier(t *testing.T) {
	if got := quoteIdentifier(`my"table`); got != `"my""table"` {
		t.Fatalf("expected the quote doubled, got %s", got)
	}
}

func TestAppendArrow_Types(t *testing.T) {
	dsn, database := newArrowTable(t, `
		id BIGINT, small INTEGER, flag BOOLEAN, score DOUBLE, name VARCHAR,
		created_at TIMESTAMP, updated_at TIMESTAMPTZ, day DATE, at_time TIME,
		amount DECIMAL(10,2), big_amount DECIMAL(38,9), doc JSON, payload VARCHAR`)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "small", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "flag", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "score", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "created_at", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
		{Name: "updated_at", Type: &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"}, Nullable: true},
		{Name: "day", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
		{Name: "at_time", Type: arrow.FixedWidthTypes.Time32ms, Nullable: true},
		{Name: "amount", Type: &arrow.Decimal128Type{Precision: 10, Scale: 2}, Nullable: true},
		// Transfer's Parquet path sends decimals as strings, which DuckDB casts.
		{Name: "big_amount", Type: arrow.BinaryTypes.String, Nullable: true},
		// JSON as text.
		{Name: "doc", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "payload", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 123456000, time.UTC)
	updatedAt := time.Date(2026, 6, 7, 8, 9, 10, 987000000, time.UTC)
	wide := strings.Repeat("w", 20*1024)

	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	// Row 1 has a value in every column.
	builder.Field(0).(*array.Int64Builder).Append(1)
	builder.Field(1).(*array.Int32Builder).Append(-7)
	builder.Field(2).(*array.BooleanBuilder).Append(true)
	builder.Field(3).(*array.Float64Builder).Append(2.5)
	builder.Field(4).(*array.StringBuilder).Append("Alice")
	builder.Field(5).(*array.TimestampBuilder).Append(arrow.Timestamp(createdAt.UnixMicro()))
	builder.Field(6).(*array.TimestampBuilder).Append(arrow.Timestamp(updatedAt.UnixMilli()))
	builder.Field(7).(*array.Date32Builder).Append(arrow.Date32FromTime(createdAt))
	builder.Field(8).(*array.Time32Builder).Append(arrow.Time32((3*3600 + 4*60 + 5) * 1000))
	builder.Field(9).(*array.Decimal128Builder).Append(decimal128.FromI64(12345))
	builder.Field(10).(*array.StringBuilder).Append("12345678901234567890.123456789")
	builder.Field(11).(*array.StringBuilder).Append(`{"a":[1,2],"b":"c"}`)
	builder.Field(12).(*array.StringBuilder).Append(wide)
	// Row 2 is null in every column but id.
	builder.Field(0).(*array.Int64Builder).Append(2)
	for i := 1; i < len(schema.Fields()); i++ {
		builder.Field(i).AppendNull()
	}
	record := builder.NewRecordBatch()
	defer record.Release()

	input := encodeIPC(t, schema, record)
	rows, bytesRead, err := AppendArrow(t.Context(), dsn, database, "main", "t", bytes.NewReader(input))
	if err != nil {
		t.Fatalf("failed to append: %v", err)
	}
	if rows != 2 {
		t.Fatalf("expected 2 rows appended, got %d", rows)
	}
	if bytesRead != uint64(len(input)) {
		t.Fatalf("expected %d bytes read, got %d", len(input), bytesRead)
	}

	result, err := Query(t.Context(), dsn, ducktape.QueryRequest{Query: `
		SELECT id, small, flag, score, name, created_at, updated_at, CAST(day AS VARCHAR) AS day,
			CAST(at_time AS VARCHAR) AS at_time, CAST(amount AS VARCHAR) AS amount,
			CAST(big_amount AS VARCHAR) AS big_amount, doc->>'b' AS doc_b, length(payload) AS payload_len
		FROM t ORDER BY id`})
	if err != nil {
		t.Fatalf("failed to query: %v", err)
	}
	if len(result) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(result))
	}
	got := result[0]
	want := map[string]any{
		"id":          int64(1),
		"small":       int32(-7),
		"flag":        true,
		"score":       2.5,
		"name":        "Alice",
		"day":         "2026-01-02",
		"at_time":     "03:04:05",
		"amount":      "123.45",
		"big_amount":  "12345678901234567890.123456789",
		"doc_b":       "c",
		"payload_len": int64(20 * 1024),
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("%s: expected %v (%T), got %v (%T)", key, value, value, got[key], got[key])
		}
	}
	if ts, ok := got["created_at"].(time.Time); !ok || !ts.Equal(createdAt) {
		t.Errorf("created_at: expected %v, got %v", createdAt, got["created_at"])
	}
	if ts, ok := got["updated_at"].(time.Time); !ok || !ts.Equal(updatedAt) {
		t.Errorf("updated_at: expected %v, got %v", updatedAt, got["updated_at"])
	}
	for key, value := range result[1] {
		if key != "id" && value != nil {
			t.Errorf("%s: expected null, got %v", key, value)
		}
	}
}

func TestAppendArrow_WideRowsManyBatches(t *testing.T) {
	original := flushBytesLimit
	t.Cleanup(func() { flushBytesLimit = original })
	// Log progress about every 2 batches.
	flushBytesLimit = 2 * 100 * 20 * 1024

	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	dsn, database := newArrowTable(t, "id BIGINT, body VARCHAR")
	schema, records := idRecords(t, 10, 100, 20*1024)
	rows, _, err := AppendArrow(t.Context(), dsn, database, "main", "t", bytes.NewReader(encodeIPC(t, schema, records...)))
	if err != nil {
		t.Fatalf("failed to append: %v", err)
	}
	if rows != 1000 {
		t.Fatalf("expected 1000 rows appended, got %d", rows)
	}
	if n := countRows(t, dsn); n != 1000 {
		t.Fatalf("expected 1000 rows in the table, got %d", n)
	}
	progress := strings.Count(logs.String(), "arrow append progress for database arrow, schema main, table t")
	if progress < 3 {
		t.Fatalf("expected progress logs about every 2 batches, got %d:\n%s", progress, logs.String())
	}
	if !strings.Contains(logs.String(), "rowsAppended=") || !strings.Contains(logs.String(), "bytesRead=") {
		t.Fatalf("expected rowsAppended and bytesRead in the progress logs:\n%s", logs.String())
	}
}

func TestAppendArrow_EmptyStream(t *testing.T) {
	dsn, database := newArrowTable(t, "id BIGINT, body VARCHAR")
	schema, _ := idRecords(t, 0, 0, 0)
	rows, bytesRead, err := AppendArrow(t.Context(), dsn, database, "main", "t", bytes.NewReader(encodeIPC(t, schema)))
	if err != nil {
		t.Fatalf("failed to append: %v", err)
	}
	if rows != 0 {
		t.Fatalf("expected 0 rows appended, got %d", rows)
	}
	if bytesRead == 0 {
		t.Fatal("expected the schema's bytes to be read")
	}
}

func TestAppendArrow_Errors(t *testing.T) {
	{
		// A schema that doesn't match the table fails before anything is written.
		dsn, database := newArrowTable(t, "id BIGINT, body VARCHAR, extra VARCHAR")
		schema, records := idRecords(t, 1, 3, 10)
		_, _, err := AppendArrow(t.Context(), dsn, database, "main", "t", bytes.NewReader(encodeIPC(t, schema, records...)))
		if err == nil || !strings.Contains(err.Error(), "arrow schema doesn't match table arrow.main.t: the stream has 2 fields but the table has 3 columns") {
			t.Fatalf("expected a schema mismatch error, got %v", err)
		}
		if n := countRows(t, dsn); n != 0 {
			t.Fatalf("expected no rows written, got %d", n)
		}
	}
	{
		// A value DuckDB can't cast to its column's type fails the whole append.
		dsn, database := newArrowTable(t, "id BIGINT, body INTEGER")
		schema, records := idRecords(t, 1, 3, 10)
		_, _, err := AppendArrow(t.Context(), dsn, database, "main", "t", bytes.NewReader(encodeIPC(t, schema, records...)))
		if err == nil || !strings.Contains(err.Error(), "Conversion Error") {
			t.Fatalf("expected a conversion error, got %v", err)
		}
		if n := countRows(t, dsn); n != 0 {
			t.Fatalf("expected no rows written, got %d", n)
		}
	}
	{
		// A missing table.
		dsn, database := newArrowTable(t, "id BIGINT, body VARCHAR")
		schema, records := idRecords(t, 1, 1, 1)
		_, _, err := AppendArrow(t.Context(), dsn, database, "main", "missing", bytes.NewReader(encodeIPC(t, schema, records...)))
		if err == nil || !strings.Contains(err.Error(), "table arrow.main.missing doesn't exist") {
			t.Fatalf("expected a missing table error, got %v", err)
		}
	}
	{
		// Input that isn't an IPC stream.
		dsn, database := newArrowTable(t, "id BIGINT, body VARCHAR")
		_, _, err := AppendArrow(t.Context(), dsn, database, "main", "t", strings.NewReader("not arrow"))
		if err == nil || !strings.Contains(err.Error(), "failed to read the arrow IPC stream") {
			t.Fatalf("expected an IPC error, got %v", err)
		}
	}
	{
		// A stream cut off after some batches writes nothing, since the append is one transaction.
		dsn, database := newArrowTable(t, "id BIGINT, body VARCHAR")
		schema, records := idRecords(t, 5, 100, 1024)
		input := encodeIPC(t, schema, records...)
		_, _, err := AppendArrow(t.Context(), dsn, database, "main", "t", bytes.NewReader(input[:len(input)*3/4]))
		if err == nil {
			t.Fatal("expected an error")
		}
		if n := countRows(t, dsn); n != 0 {
			t.Fatalf("expected no rows written, got %d", n)
		}
	}
}

// TestAppendArrow_Client runs the Go client against the route over h2c, into a local DuckDB file.
func TestAppendArrow_Client(t *testing.T) {
	mux := http.NewServeMux()
	RegisterApiRoutesWithAuth(mux, auth.Config{})
	server := httptest.NewServer(h2c.NewHandler(mux, &http2.Server{}))
	t.Cleanup(server.Close)
	client := ducktape.NewClient(server.URL)
	unmarshal := func(b []byte) (*ducktape.AppendResponse, error) {
		var resp ducktape.AppendResponse
		return &resp, json.Unmarshal(b, &resp)
	}

	{
		dsn, database := newArrowTable(t, "id BIGINT, body VARCHAR")
		schema, records := idRecords(t, 3, 50, 20*1024)
		reader, err := array.NewRecordReader(schema, records)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Release()
		resp, err := client.AppendArrow(t.Context(), dsn, database, "main", "t", reader, unmarshal)
		if err != nil {
			t.Fatalf("failed to append: %v", err)
		}
		if resp.Error != nil {
			t.Fatalf("unexpected server error: %s", *resp.Error)
		}
		if resp.RowsAppended != 150 {
			t.Fatalf("expected 150 rows appended, got %d", resp.RowsAppended)
		}
		if n := countRows(t, dsn); n != 150 {
			t.Fatalf("expected 150 rows in the table, got %d", n)
		}
	}
	{
		// The server's schema mismatch error comes back in the response.
		dsn, database := newArrowTable(t, "id BIGINT")
		schema, records := idRecords(t, 1, 1, 1)
		reader, err := array.NewRecordReader(schema, records)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Release()
		resp, err := client.AppendArrow(t.Context(), dsn, database, "main", "t", reader, unmarshal)
		if err != nil {
			t.Fatalf("unexpected client error: %v", err)
		}
		if resp.Error == nil || !strings.Contains(*resp.Error, "arrow schema doesn't match table") {
			t.Fatalf("expected a schema mismatch error, got %+v", resp)
		}
	}
}

func TestHandleAppendArrow_BadRequest(t *testing.T) {
	mux := http.NewServeMux()
	RegisterApiRoutesWithAuth(mux, auth.Config{})
	server := httptest.NewServer(h2c.NewHandler(mux, &http2.Server{}))
	t.Cleanup(server.Close)

	{
		// A missing table header is a bad request.
		req, err := http.NewRequestWithContext(context.Background(), "POST", server.URL+ducktape.AppendArrowRoute, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set(ducktape.DuckDBConnectionStringHeader, "x.db")
		req.Header.Set(ducktape.DuckDBDatabaseHeader, "x")
		client := &http.Client{Transport: &http2.Transport{AllowHTTP: true, DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, addr)
		}}}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body ducktape.AppendResponse
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusBadRequest || body.Error == nil || !strings.Contains(*body.Error, ducktape.DuckDBTableHeader) {
			t.Fatalf("expected a bad request about the table header, got %d %+v", resp.StatusCode, body)
		}
	}
	{
		// HTTP/1.1 is refused, like /api/append.
		resp, err := http.Post(server.URL+ducktape.AppendArrowRoute, "application/octet-stream", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected a bad request, got %d", resp.StatusCode)
		}
	}
}

func TestAppendArrow_Concurrent(t *testing.T) {
	dsn, database := newArrowTable(t, "id BIGINT, body VARCHAR")
	schema, records := idRecords(t, 4, 50, 1024)
	input := encodeIPC(t, schema, records...)
	const streams = 8
	errs := make(chan error, streams)
	for range streams {
		go func() {
			_, _, err := AppendArrow(t.Context(), dsn, database, "main", "t", bytes.NewReader(input))
			errs <- err
		}()
	}
	for range streams {
		if err := <-errs; err != nil {
			t.Errorf("concurrent append failed: %v", err)
		}
	}
	if n := countRows(t, dsn); n != streams*200 {
		t.Fatalf("expected %d rows, got %d", streams*200, n)
	}
}
