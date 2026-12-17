//go:build duckdb_arrow

package api

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/memory/mallocator"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
)

func buildArrowIPC(t *testing.T, schema *arrow.Schema, batches ...func(*array.RecordBuilder)) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	for _, fill := range batches {
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		fill(b)
		rec := b.NewRecordBatch()
		b.Release()
		err := writer.Write(rec)
		rec.Release()
		if err != nil {
			t.Fatalf("failed to write arrow record: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close arrow ipc writer: %v", err)
	}
	return buf.Bytes()
}

func TestAppendArrow(t *testing.T) {
	ctx := context.Background()

	t.Run("basic multi-batch stream with nulls and types", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow.db"

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE items (id BIGINT, name VARCHAR, active BOOLEAN, created_at TIMESTAMP)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ts := arrow.Timestamp(time.Date(2025, 3, 15, 14, 30, 0, 0, time.UTC).UnixMicro())
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "active", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
			{Name: "created_at", Type: &arrow.TimestampType{Unit: arrow.Microsecond}},
		}, nil)

		ipcData := buildArrowIPC(t, schema,
			func(b *array.RecordBuilder) {
				b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
				b.Field(1).(*array.StringBuilder).Append("Alice")
				b.Field(1).(*array.StringBuilder).AppendNull()
				b.Field(2).(*array.BooleanBuilder).AppendValues([]bool{true, false}, nil)
				b.Field(3).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{ts, ts}, nil)
			},
			func(b *array.RecordBuilder) {
				b.Field(0).(*array.Int64Builder).Append(3)
				b.Field(1).(*array.StringBuilder).Append("Charlie")
				b.Field(2).(*array.BooleanBuilder).AppendNull()
				b.Field(3).(*array.TimestampBuilder).Append(ts)
			},
		)

		rowsAppended, bytesRead, err := AppendArrow(ctx, dsn, "test_append_arrow", "main", "items", bytes.NewReader(ipcData))
		if err != nil {
			t.Fatalf("AppendArrow failed: %v", err)
		}
		if rowsAppended != 3 {
			t.Fatalf("expected 3 rows appended, got %d", rowsAppended)
		}
		if bytesRead != uint64(len(ipcData)) {
			t.Fatalf("expected %d bytes read, got %d", len(ipcData), bytesRead)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: "SELECT id, name, active FROM items ORDER BY id",
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}
		if len(result) != 3 {
			t.Fatalf("expected 3 rows, got %d", len(result))
		}
		if result[0]["name"] != "Alice" {
			t.Errorf("row 0 name = %v, want Alice", result[0]["name"])
		}
		if result[1]["name"] != nil {
			t.Errorf("row 1 name = %v, want nil", result[1]["name"])
		}
		if result[2]["active"] != nil {
			t.Errorf("row 2 active = %v, want nil", result[2]["active"])
		}
	})

	t.Run("matches columns by name regardless of order", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow_byname.db"

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE users (id BIGINT, name VARCHAR, note VARCHAR DEFAULT 'none')`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		schema := arrow.NewSchema([]arrow.Field{
			{Name: "name", Type: arrow.BinaryTypes.String},
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		}, nil)
		ipcData := buildArrowIPC(t, schema, func(b *array.RecordBuilder) {
			b.Field(0).(*array.StringBuilder).Append("Bob")
			b.Field(1).(*array.Int64Builder).Append(42)
		})

		rowsAppended, _, err := AppendArrow(ctx, dsn, "test_append_arrow_byname", "main", "users", bytes.NewReader(ipcData))
		if err != nil {
			t.Fatalf("AppendArrow failed: %v", err)
		}
		if rowsAppended != 1 {
			t.Fatalf("expected 1 row appended, got %d", rowsAppended)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: "SELECT id, name, note FROM users",
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}
		if len(result) != 1 {
			t.Fatalf("expected 1 row, got %d", len(result))
		}
		if result[0]["id"] != int64(42) {
			t.Errorf("id = %v, want 42", result[0]["id"])
		}
		if result[0]["name"] != "Bob" {
			t.Errorf("name = %v, want Bob", result[0]["name"])
		}
		if result[0]["note"] != "none" {
			t.Errorf("note = %v, want none", result[0]["note"])
		}
	})

	t.Run("schema only with zero batches", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow_zero.db"

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ipcData := buildArrowIPC(t, testArrowSchema)
		rowsAppended, bytesRead, err := AppendArrow(ctx, dsn, "test_append_arrow_zero", "main", "items", bytes.NewReader(ipcData))
		if err != nil {
			t.Fatalf("AppendArrow failed: %v", err)
		}
		if rowsAppended != 0 {
			t.Fatalf("expected 0 rows appended, got %d", rowsAppended)
		}
		if bytesRead == 0 {
			t.Fatal("expected bytesRead > 0 for schema-only stream")
		}
	})

	t.Run("empty input returns zero", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow_empty.db"
		rowsAppended, bytesRead, err := AppendArrow(ctx, dsn, "test_append_arrow_empty", "main", "items", bytes.NewReader(nil))
		if err != nil {
			t.Fatalf("expected no error on empty input, got %v", err)
		}
		if rowsAppended != 0 {
			t.Fatalf("expected 0 rows, got %d", rowsAppended)
		}
		if bytesRead != 0 {
			t.Fatalf("expected 0 bytes, got %d", bytesRead)
		}
	})

	t.Run("invalid arrow IPC returns error", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow_invalid.db"
		_, _, err := AppendArrow(ctx, dsn, "test_append_arrow_invalid", "main", "items", strings.NewReader("not arrow ipc"))
		if err == nil {
			t.Fatal("expected error for invalid arrow IPC, got nil")
		}
	})

	t.Run("truncated multi-batch arrow IPC stream rolls back cleanly", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow_truncated.db"

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		full := buildArrowIPC(t, testArrowSchema,
			func(b *array.RecordBuilder) {
				b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
				b.Field(1).(*array.StringBuilder).AppendValues([]string{"a", "b", "c"}, nil)
			},
			func(b *array.RecordBuilder) {
				b.Field(0).(*array.Int64Builder).AppendValues([]int64{4, 5, 6}, nil)
				b.Field(1).(*array.StringBuilder).AppendValues([]string{"d", "e", "f"}, nil)
			},
		)
		truncated := full[:len(full)-10]
		_, _, err = AppendArrow(ctx, dsn, "test_append_arrow_truncated", "main", "items", bytes.NewReader(truncated))
		if err == nil {
			t.Fatal("expected error for truncated arrow IPC stream, got nil")
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{Query: "SELECT COUNT(*) AS cnt FROM items"})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}
		if result[0]["cnt"] != int64(0) {
			t.Fatalf("expected 0 committed rows after rollback, got %v", result[0]["cnt"])
		}
	})

	t.Run("boundary-truncated stream missing EOS marker rolls back cleanly", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow_missing_eos.db"

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		full := arrowStream(t, 10)
		withoutEOS := full[:len(full)-8]
		_, _, err = AppendArrow(ctx, dsn, "test_append_arrow_missing_eos", "main", "items", bytes.NewReader(withoutEOS))
		if err == nil {
			t.Fatal("expected error for stream missing EOS marker, got nil")
		}
		if !strings.Contains(err.Error(), "end-of-stream marker") {
			t.Fatalf("expected end-of-stream marker error, got %v", err)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{Query: "SELECT COUNT(*) AS cnt FROM items"})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}
		if result[0]["cnt"] != int64(0) {
			t.Fatalf("expected 0 committed rows after rollback, got %v", result[0]["cnt"])
		}
	})

	t.Run("concatenated arrow IPC streams are rejected without partial commit", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow_concat.db"

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		stream1 := arrowStream(t, 5)
		stream2 := arrowStream(t, 5)
		concat := append(append([]byte(nil), stream1...), stream2...)
		_, _, err = AppendArrow(ctx, dsn, "test_append_arrow_concat", "main", "items", bytes.NewReader(concat))
		if err == nil {
			t.Fatal("expected error for concatenated arrow IPC streams, got nil")
		}
		if !strings.Contains(err.Error(), "trailing bytes") {
			t.Fatalf("expected trailing bytes error, got %v", err)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{Query: "SELECT COUNT(*) AS cnt FROM items"})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}
		if result[0]["cnt"] != int64(0) {
			t.Fatalf("expected 0 committed rows after rollback, got %v", result[0]["cnt"])
		}
	})

	t.Run("legacy 4-byte EOS marker stream succeeds", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow_legacy_eos.db"

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		// Replace the 8-byte continuation EOS marker with the legacy 4-byte zero EOS marker.
		full := arrowStream(t, 4)
		legacy := append(append([]byte(nil), full[:len(full)-8]...), 0x00, 0x00, 0x00, 0x00)
		rowsAppended, _, err := AppendArrow(ctx, dsn, "test_append_arrow_legacy_eos", "main", "items", bytes.NewReader(legacy))
		if err != nil {
			t.Fatalf("expected legacy 4-byte EOS stream to succeed, got %v", err)
		}
		if rowsAppended != 4 {
			t.Fatalf("expected 4 rows appended, got %d", rowsAppended)
		}
	})

	t.Run("rich DuckDB types round-trip accurately", func(t *testing.T) {
		dsn := t.TempDir() + "/test_append_arrow_types.db"

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE typed (
					id BIGINT,
					score DOUBLE,
					amount DECIMAL(10,2),
					flag BOOLEAN,
					d DATE,
					ts TIMESTAMP,
					raw BLOB,
					tags VARCHAR[]
				)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		decType := &arrow.Decimal128Type{Precision: 10, Scale: 2}
		listType := arrow.ListOf(arrow.BinaryTypes.String)
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "score", Type: arrow.PrimitiveTypes.Float64},
			{Name: "amount", Type: decType},
			{Name: "flag", Type: arrow.FixedWidthTypes.Boolean},
			{Name: "d", Type: arrow.FixedWidthTypes.Date32},
			{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Microsecond}},
			{Name: "raw", Type: arrow.BinaryTypes.Binary},
			{Name: "tags", Type: listType},
		}, nil)

		day := arrow.Date32FromTime(time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC))
		ts := arrow.Timestamp(time.Date(2025, 6, 1, 12, 34, 56, 0, time.UTC).UnixMicro())
		decVal := decimal128.FromI64(123456)

		ipcData := buildArrowIPC(t, schema, func(b *array.RecordBuilder) {
			b.Field(0).(*array.Int64Builder).Append(7)
			b.Field(1).(*array.Float64Builder).Append(3.5)
			b.Field(2).(*array.Decimal128Builder).Append(decVal)
			b.Field(3).(*array.BooleanBuilder).Append(true)
			b.Field(4).(*array.Date32Builder).Append(day)
			b.Field(5).(*array.TimestampBuilder).Append(ts)
			b.Field(6).(*array.BinaryBuilder).Append([]byte{0xde, 0xad, 0xbe, 0xef})
			lb := b.Field(7).(*array.ListBuilder)
			lb.Append(true)
			vb := lb.ValueBuilder().(*array.StringBuilder)
			vb.Append("alpha")
			vb.Append("beta")
		})

		rowsAppended, _, err := AppendArrow(ctx, dsn, "test_append_arrow_types", "main", "typed", bytes.NewReader(ipcData))
		if err != nil {
			t.Fatalf("AppendArrow failed: %v", err)
		}
		if rowsAppended != 1 {
			t.Fatalf("expected 1 row appended, got %d", rowsAppended)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: `SELECT id, score, amount::VARCHAR AS amount, flag, d::VARCHAR AS d, ts::VARCHAR AS ts, hex(raw) AS raw_hex, tags[1] AS tag1, tags[2] AS tag2 FROM typed`,
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}
		if len(result) != 1 {
			t.Fatalf("expected 1 row, got %d", len(result))
		}
		row := result[0]
		if row["id"] != int64(7) {
			t.Errorf("id = %v, want 7", row["id"])
		}
		if row["score"] != 3.5 {
			t.Errorf("score = %v, want 3.5", row["score"])
		}
		if row["amount"] != "1234.56" {
			t.Errorf("amount = %v, want 1234.56", row["amount"])
		}
		if row["flag"] != true {
			t.Errorf("flag = %v, want true", row["flag"])
		}
		if row["d"] != "2025-06-01" {
			t.Errorf("d = %v, want 2025-06-01", row["d"])
		}
		if row["ts"] != "2025-06-01 12:34:56" {
			t.Errorf("ts = %v, want 2025-06-01 12:34:56", row["ts"])
		}
		if row["raw_hex"] != "DEADBEEF" {
			t.Errorf("raw_hex = %v, want DEADBEEF", row["raw_hex"])
		}
		if row["tag1"] != "alpha" {
			t.Errorf("tag1 = %v, want alpha", row["tag1"])
		}
		if row["tag2"] != "beta" {
			t.Errorf("tag2 = %v, want beta", row["tag2"])
		}
	})
}

func TestHandleAppendArrowHTTP2(t *testing.T) {
	dsn := t.TempDir() + "/test_http_arrow.db"
	ctx := context.Background()

	_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{
			{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`},
		},
	})
	if err != nil {
		t.Fatalf("failed to create table: %v", err)
	}

	mux := http.NewServeMux()
	RegisterApiRoutes(mux)
	server := httptest.NewServer(h2c.NewHandler(mux, &http2.Server{}))
	t.Cleanup(server.Close)

	ipcData := arrowStream(t, 25)
	client := ducktape.NewClient(server.URL)

	chunks := func(yield func([]byte, error) bool) {
		mid := len(ipcData) / 2
		if !yield(ipcData[:mid], nil) {
			return
		}
		yield(ipcData[mid:], nil)
	}

	resp, err := client.AppendArrow(ctx, dsn, "test_http_arrow", "main", "items", chunks, func(b []byte) (*ducktape.AppendResponse, error) {
		var r ducktape.AppendResponse
		return &r, json.Unmarshal(b, &r)
	})
	if err != nil {
		t.Fatalf("AppendArrow HTTP call failed: %v", err)
	}
	if resp.Error != nil {
		t.Fatalf("AppendArrow returned server error: %s", *resp.Error)
	}
	if resp.RowsAppended != 25 {
		t.Fatalf("expected 25 rows appended, got %d", resp.RowsAppended)
	}

	result, err := Query(ctx, dsn, ducktape.QueryRequest{
		Query: "SELECT COUNT(*) AS cnt FROM items",
	})
	if err != nil {
		t.Fatalf("failed to query: %v", err)
	}
	if result[0]["cnt"] != int64(25) {
		t.Fatalf("expected 25 rows in table, got %v", result[0]["cnt"])
	}
}

func TestHandleAppendArrowMissingHeader(t *testing.T) {
	mux := http.NewServeMux()
	RegisterApiRoutes(mux)
	server := httptest.NewServer(h2c.NewHandler(mux, &http2.Server{}))
	t.Cleanup(server.Close)

	client := ducktape.NewClient(server.URL)
	chunks := func(yield func([]byte, error) bool) {
		yield([]byte("ignored"), nil)
	}

	resp, err := client.AppendArrow(context.Background(), "test.db", "db", "main", "", chunks, func(b []byte) (*ducktape.AppendResponse, error) {
		var r ducktape.AppendResponse
		return &r, json.Unmarshal(b, &r)
	})
	if err != nil {
		t.Fatalf("unexpected client error: %v", err)
	}
	if resp.Error == nil {
		t.Fatal("expected server error for missing table header")
	}
	if !strings.Contains(*resp.Error, ducktape.DuckDBTableHeader) {
		t.Fatalf("expected error to mention %s, got %q", ducktape.DuckDBTableHeader, *resp.Error)
	}
}

func TestHandleAppendArrowHTTP1Rejected(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, ducktape.AppendArrowRoute, io.NopCloser(bytes.NewReader(nil)))
	req.ProtoMajor = 1
	req.Proto = "HTTP/1.1"
	w := httptest.NewRecorder()

	handleAppendArrow(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for HTTP/1.1, got %d", w.Code)
	}
}

func TestAppendArrow_MallocatorZeroLeak(t *testing.T) {
	ctx := t.Context()
	schema := testArrowSchema
	batchFill := func(start int64) func(*array.RecordBuilder) {
		return func(b *array.RecordBuilder) {
			idB := b.Field(0).(*array.Int64Builder)
			nameB := b.Field(1).(*array.StringBuilder)
			for i := range int64(250) {
				idB.Append(start + i)
				nameB.Append("row-payload-value")
			}
		}
	}
	multiBatch := buildArrowIPC(t, schema, batchFill(0), batchFill(250), batchFill(500))
	dupPKStream := buildArrowIPC(t, schema, batchFill(0), batchFill(0))

	createItems := func(t *testing.T, dsn, ddl string) {
		t.Helper()
		if _, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{{Query: ddl}},
		}); err != nil {
			t.Fatalf("failed to create table: %v", err)
		}
	}

	assertZeroAllocated := func(t *testing.T, alloc *mallocator.Mallocator) {
		t.Helper()
		if got := alloc.AllocatedBytes(); got != 0 {
			t.Fatalf("C-heap leak detected: AllocatedBytes() = %d, want 0", got)
		}
	}

	t.Run("happy path multi-batch", func(t *testing.T) {
		dsn := t.TempDir() + "/leak_ok.db"
		createItems(t, dsn, `CREATE TABLE items (id BIGINT, name VARCHAR)`)
		alloc := mallocator.NewMallocator()
		rows, _, err := appendArrow(ctx, dsn, "leak_ok", "main", "items", bytes.NewReader(multiBatch), alloc)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rows != 750 {
			t.Fatalf("expected 750 rows, got %d", rows)
		}
		assertZeroAllocated(t, alloc)

		views, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: `SELECT view_name FROM duckdb_views() WHERE view_name LIKE '__ducktape_arrow_%'`,
		})
		if err != nil {
			t.Fatalf("failed to query duckdb_views: %v", err)
		}
		if len(views) != 0 {
			t.Fatalf("expected 0 leaked __ducktape_arrow views, got %+v", views)
		}
	})

	t.Run("truncated mid-batch", func(t *testing.T) {
		dsn := t.TempDir() + "/leak_trunc.db"
		createItems(t, dsn, `CREATE TABLE items (id BIGINT, name VARCHAR)`)
		alloc := mallocator.NewMallocator()
		if _, _, err := appendArrow(ctx, dsn, "leak_trunc", "main", "items", bytes.NewReader(multiBatch[:len(multiBatch)-200]), alloc); err == nil {
			t.Fatal("expected truncation error, got nil")
		}
		assertZeroAllocated(t, alloc)
	})

	t.Run("missing EOS marker", func(t *testing.T) {
		dsn := t.TempDir() + "/leak_noeos.db"
		createItems(t, dsn, `CREATE TABLE items (id BIGINT, name VARCHAR)`)
		alloc := mallocator.NewMallocator()
		if _, _, err := appendArrow(ctx, dsn, "leak_noeos", "main", "items", bytes.NewReader(multiBatch[:len(multiBatch)-8]), alloc); err == nil {
			t.Fatal("expected missing EOS error, got nil")
		}
		assertZeroAllocated(t, alloc)
	})

	t.Run("trailing bytes", func(t *testing.T) {
		dsn := t.TempDir() + "/leak_trail.db"
		createItems(t, dsn, `CREATE TABLE items (id BIGINT, name VARCHAR)`)
		concat := append(append([]byte(nil), multiBatch...), multiBatch...)
		alloc := mallocator.NewMallocator()
		if _, _, err := appendArrow(ctx, dsn, "leak_trail", "main", "items", bytes.NewReader(concat), alloc); err == nil {
			t.Fatal("expected trailing bytes error, got nil")
		}
		assertZeroAllocated(t, alloc)
	})

	t.Run("missing target table SQL error", func(t *testing.T) {
		dsn := t.TempDir() + "/leak_sqlerr.db"
		alloc := mallocator.NewMallocator()
		if _, _, err := appendArrow(ctx, dsn, "leak_sqlerr", "main", "does_not_exist", bytes.NewReader(multiBatch), alloc); err == nil {
			t.Fatal("expected SQL error, got nil")
		}
		assertZeroAllocated(t, alloc)
	})

	t.Run("duplicate primary key mid-stream SQL error", func(t *testing.T) {
		dsn := t.TempDir() + "/leak_pk.db"
		createItems(t, dsn, `CREATE TABLE items (id BIGINT PRIMARY KEY, name VARCHAR)`)
		alloc := mallocator.NewMallocator()
		if _, _, err := appendArrow(ctx, dsn, "leak_pk", "main", "items", bytes.NewReader(dupPKStream), alloc); err == nil {
			t.Fatal("expected primary key conflict error, got nil")
		}
		assertZeroAllocated(t, alloc)
	})
}

type failOnReadReader struct {
	t *testing.T
}

func (f failOnReadReader) Read([]byte) (int, error) {
	f.t.Error("expected Read not to be called when context is already canceled")
	return 0, io.EOF
}

type cancelOnEOFReader struct {
	r      io.Reader
	cancel context.CancelFunc
}

func (c *cancelOnEOFReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if errors.Is(err, io.EOF) {
		c.cancel()
	}
	return n, err
}

func TestAppendArrow_CanceledContext(t *testing.T) {
	t.Run("already canceled before start does not read input", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		dsn := t.TempDir() + "/cancel_start.db"
		_, _, err := AppendArrow(ctx, dsn, "cancel_start", "main", "items", failOnReadReader{t: t})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("canceled before commit rolls back without committing", func(t *testing.T) {
		dsn := t.TempDir() + "/cancel_commit.db"
		if _, err := Execute(t.Context(), dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`}},
		}); err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r := &cancelOnEOFReader{r: bytes.NewReader(arrowStream(t, 10)), cancel: cancel}

		_, _, err := AppendArrow(ctx, dsn, "cancel_commit", "main", "items", r)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}

		result, err := Query(t.Context(), dsn, ducktape.QueryRequest{Query: "SELECT COUNT(*) AS cnt FROM items"})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}
		if result[0]["cnt"] != int64(0) {
			t.Fatalf("expected 0 committed rows after rollback, got %v", result[0]["cnt"])
		}
	})
}

func TestAppendArrow_DropsViewOnSuccessAndError(t *testing.T) {
	ctx := t.Context()
	dsn := t.TempDir() + "/views.db"
	if _, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`}},
	}); err != nil {
		t.Fatalf("failed to create table: %v", err)
	}

	assertNoViews := func(t *testing.T) {
		t.Helper()
		views, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: `SELECT view_name FROM duckdb_views() WHERE view_name LIKE '__ducktape_arrow_%'`,
		})
		if err != nil {
			t.Fatalf("failed to query duckdb_views: %v", err)
		}
		if len(views) != 0 {
			t.Fatalf("expected 0 leaked views, got %+v", views)
		}
	}

	// Simulate two sequential appends across a process restart (arrowViewSeq reset to 0).
	if _, _, err := AppendArrow(ctx, dsn, "views", "main", "items", bytes.NewReader(arrowStream(t, 5))); err != nil {
		t.Fatalf("first AppendArrow failed: %v", err)
	}
	assertNoViews(t)

	arrowViewSeq.Store(0)
	if _, _, err := AppendArrow(ctx, dsn, "views", "main", "items", bytes.NewReader(arrowStream(t, 5))); err != nil {
		t.Fatalf("second AppendArrow after seq reset failed: %v", err)
	}
	assertNoViews(t)

	// Failed append (missing target table) must also drop its registered view.
	if _, _, err := AppendArrow(ctx, dsn, "views", "main", "nonexistent", bytes.NewReader(arrowStream(t, 5))); err == nil {
		t.Fatal("expected error for missing table")
	}
	assertNoViews(t)

	// Concurrent appends must not conflict on view creation/cleanup or leave views behind.
	const workers = 4
	errCh := make(chan error, workers)
	for range workers {
		go func() {
			_, _, err := AppendArrow(ctx, dsn, "views", "main", "items", bytes.NewReader(arrowStream(t, 10)))
			errCh <- err
		}()
	}
	for range workers {
		if err := <-errCh; err != nil {
			t.Fatalf("concurrent AppendArrow failed: %v", err)
		}
	}
	assertNoViews(t)
}

// cancelAtReader serves the first n bytes of r, then cancels the request context and either fails like a dropped
// connection or keeps serving the rest of the stream.
type cancelAtReader struct {
	r          *bytes.Reader
	n          int
	cancel     context.CancelFunc
	disconnect bool
}

func (c *cancelAtReader) Read(p []byte) (int, error) {
	if c.n > 0 {
		n, err := c.r.Read(p[:min(len(p), c.n)])
		c.n -= n
		return n, err
	}
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
		// Let anything watching the context react before the append moves on.
		time.Sleep(20 * time.Millisecond)
	}
	if c.disconnect {
		return 0, io.ErrUnexpectedEOF
	}
	return c.r.Read(p)
}

func TestAppendArrow_CanceledContextDropsView(t *testing.T) {
	fill := func(b *array.RecordBuilder) {
		for i := range int64(5000) {
			b.Field(0).(*array.Int64Builder).Append(i)
			b.Field(1).(*array.StringBuilder).Append("row-payload-value")
		}
	}
	stream := buildArrowIPC(t, testArrowSchema, fill, fill, fill, fill)

	for _, tc := range []struct {
		name       string
		cancelAt   int
		disconnect bool
	}{
		{name: "client disconnects mid-insert", cancelAt: len(stream) / 2, disconnect: true},
		{name: "canceled mid-insert", cancelAt: len(stream) / 2},
		{name: "canceled after insert before commit", cancelAt: len(stream)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dsn := t.TempDir() + "/cancel_view.db"
			if _, err := Execute(t.Context(), dsn, ducktape.ExecuteRequest{
				Statements: []ducktape.ExecuteStatement{{Query: `CREATE TABLE items (id BIGINT, name VARCHAR)`}},
			}); err != nil {
				t.Fatalf("failed to create table: %v", err)
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r := &cancelAtReader{r: bytes.NewReader(stream), n: tc.cancelAt, cancel: cancel, disconnect: tc.disconnect}
			alloc := mallocator.NewMallocator()
			if _, _, err := appendArrow(ctx, dsn, "cancel_view", "main", "items", r, alloc); err == nil {
				t.Fatal("expected error from canceled append, got nil")
			}
			if got := alloc.AllocatedBytes(); got != 0 {
				t.Errorf("C-heap leak detected: AllocatedBytes() = %d, want 0", got)
			}

			views, err := Query(t.Context(), dsn, ducktape.QueryRequest{
				Query: `SELECT view_name FROM duckdb_views() WHERE view_name LIKE '__ducktape_arrow_%'`,
			})
			if err != nil {
				t.Fatalf("failed to query duckdb_views: %v", err)
			}
			if len(views) != 0 {
				t.Errorf("expected 0 leaked views, got %+v", views)
			}

			rows, err := Query(t.Context(), dsn, ducktape.QueryRequest{Query: "SELECT COUNT(*) AS cnt FROM items"})
			if err != nil {
				t.Fatalf("failed to count rows: %v", err)
			}
			if rows[0]["cnt"] != int64(0) {
				t.Errorf("expected 0 committed rows, got %v", rows[0]["cnt"])
			}
		})
	}
}

func TestAppendArrow_SilentBody(t *testing.T) {
	const eosBytes = 8
	schemaOnly := buildArrowIPC(t, testArrowSchema)
	full := arrowStream(t, 2000)

	t.Run("before any byte", func(t *testing.T) {
		assertSilentAppendFails(t, ducktape.AppendArrowRoute, nil)
	})
	t.Run("in the middle of the schema", func(t *testing.T) {
		assertSilentAppendFails(t, ducktape.AppendArrowRoute, schemaOnly[:40])
	})
	t.Run("after the schema", func(t *testing.T) {
		assertSilentAppendFails(t, ducktape.AppendArrowRoute, schemaOnly[:len(schemaOnly)-eosBytes])
	})
	t.Run("in the middle of a batch", func(t *testing.T) {
		assertSilentAppendFails(t, ducktape.AppendArrowRoute, full[:len(full)-2000])
	})
	t.Run("between batches", func(t *testing.T) {
		assertSilentAppendFails(t, ducktape.AppendArrowRoute, full[:len(full)-eosBytes])
	})
	t.Run("after the end-of-stream marker", func(t *testing.T) {
		assertSilentAppendFails(t, ducktape.AppendArrowRoute, full)
	})
}

func TestAppendArrow_ClientCancelled(t *testing.T) {
	logs := captureLogs(t)
	dsn := t.TempDir() + "/cancelled.db"
	createItems(t, dsn)

	full := arrowStream(t, 2000)
	req := startAppend(t, ducktape.AppendArrowRoute, dsn, "cancelled")
	if _, err := req.body.Write(full[:len(full)-2000]); err != nil {
		t.Fatalf("failed to send the prefix: %v", err)
	}
	req.cancel()

	select {
	case <-req.handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("append still running 5s after the client cancelled")
	}
	if !strings.Contains(logs.String(), "returning internal server error") {
		t.Fatalf("expected the cancelled append to be logged, got %q", logs.String())
	}
	if n := countItems(t, dsn); n != 0 {
		t.Fatalf("expected 0 committed rows, got %d", n)
	}
}
