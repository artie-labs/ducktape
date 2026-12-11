package ducktape

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

var testArrowSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int64},
	{Name: "name", Type: arrow.BinaryTypes.String},
}, nil)

// testRecords returns count record batches of rows rows each.
func testRecords(t *testing.T, count, rows int) []arrow.RecordBatch {
	t.Helper()
	builder := array.NewRecordBuilder(memory.DefaultAllocator, testArrowSchema)
	defer builder.Release()
	var records []arrow.RecordBatch
	for range count {
		for id := range rows {
			builder.Field(0).(*array.Int64Builder).Append(int64(id))
			builder.Field(1).(*array.StringBuilder).Append("row")
		}
		record := builder.NewRecordBatch()
		t.Cleanup(record.Release)
		records = append(records, record)
	}
	return records
}

// errReader is a record reader that yields its records, then fails with err.
type errReader struct {
	array.RecordReader
	err error
}

func (r errReader) Err() error { return r.err }

func unmarshalAppendResponse(b []byte) (*AppendResponse, error) {
	var resp AppendResponse
	return &resp, json.Unmarshal(b, &resp)
}

// decodeBody returns the schema and the row count of each record batch in an IPC stream.
func decodeBody(t *testing.T, body []byte) (*arrow.Schema, []int64) {
	t.Helper()
	reader, err := ipc.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("failed to read IPC: %v", err)
	}
	defer reader.Release()
	var counts []int64
	for reader.Next() {
		counts = append(counts, reader.RecordBatch().NumRows())
	}
	if err := reader.Err(); err != nil {
		t.Fatalf("failed to read IPC: %v", err)
	}
	return reader.Schema(), counts
}

func TestAppendArrow(t *testing.T) {
	var gotPath, gotTable, gotSchema string
	var gotBody []byte
	server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotTable = r.Header.Get(DuckDBTableHeader)
		gotSchema = r.Header.Get(DuckDBSchemaHeader)
		gotBody, _ = io.ReadAll(r.Body)
		_ = json.NewEncoder(w).Encode(AppendResponse{RowsAppended: 7})
	})
	{
		// The batches go out as one IPC stream to the arrow route, with the target in headers.
		reader, err := array.NewRecordReader(testArrowSchema, testRecords(t, 3, 5))
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Release()
		resp, err := NewClient(server.URL).AppendArrow(t.Context(), "dsn", "db", "s", "t", reader, unmarshalAppendResponse)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp.RowsAppended != 7 {
			t.Fatalf("expected the server's row count, got %d", resp.RowsAppended)
		}
		if gotPath != AppendArrowRoute || gotTable != "t" || gotSchema != "s" {
			t.Fatalf("expected the arrow route and target headers, got %q %q %q", gotPath, gotTable, gotSchema)
		}
		schema, counts := decodeBody(t, gotBody)
		if !schema.Equal(testArrowSchema) {
			t.Fatalf("expected the schema, got %s", schema)
		}
		if len(counts) != 3 || counts[0] != 5 || counts[1] != 5 || counts[2] != 5 {
			t.Fatalf("expected 3 batches of 5 rows, got %v", counts)
		}
	}
	{
		// A reader with no batches still sends the schema.
		reader, err := array.NewRecordReader(testArrowSchema, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Release()
		if _, err := NewClient(server.URL).AppendArrow(t.Context(), "dsn", "db", "s", "t", reader, unmarshalAppendResponse); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		schema, counts := decodeBody(t, gotBody)
		if !schema.Equal(testArrowSchema) || len(counts) != 0 {
			t.Fatalf("expected the schema and no batches, got %s %v", schema, counts)
		}
	}
	{
		// An error from the reader comes back from AppendArrow, so callers can match it.
		inner, err := array.NewRecordReader(testArrowSchema, testRecords(t, 2, 1))
		if err != nil {
			t.Fatal(err)
		}
		defer inner.Release()
		server := newTestServer(t, readAllHandler)
		_, err = NewClient(server.URL).AppendArrow(t.Context(), "dsn", "db", "s", "t", errReader{RecordReader: inner, err: stopError{}}, unmarshalAppendResponse)
		if !errors.Is(err, stopError{}) {
			t.Fatalf("expected the reader's error, got %v", err)
		}
	}
}
