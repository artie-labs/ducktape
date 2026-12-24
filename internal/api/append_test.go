package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	_ "github.com/duckdb/duckdb-go/v2"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func TestEnvIntDefault(t *testing.T) {
	const key = "DUCKTAPE_TEST_ENV_INT"

	tests := []struct {
		name        string
		value       string
		unset       bool
		fallback    int
		want        int
		wantWarnSub string // substring expected in slog warn output; empty means no warning expected
	}{
		{name: "unset returns fallback", unset: true, fallback: 100, want: 100},
		{name: "empty returns fallback", value: "", fallback: 100, want: 100},
		{name: "valid positive int", value: "32", fallback: 100, want: 32},
		{name: "non-numeric returns fallback and warns", value: "garbage", fallback: 100, want: 100, wantWarnSub: "Invalid value"},
		{name: "zero returns fallback and warns", value: "0", fallback: 100, want: 100, wantWarnSub: "Non-positive value"},
		{name: "negative returns fallback and warns", value: "-5", fallback: 100, want: 100, wantWarnSub: "Non-positive value"},
		{name: "large value accepted", value: "67108864", fallback: 100, want: 67108864},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.unset {
				os.Unsetenv(key)
			} else {
				t.Setenv(key, tc.value)
			}

			// Capture slog output to assert warning behaviour.
			var buf bytes.Buffer
			prevDefault := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
			t.Cleanup(func() { slog.SetDefault(prevDefault) })

			if got := envIntDefault(key, tc.fallback); got != tc.want {
				t.Errorf("envIntDefault(%q, %d) with value=%q = %d, want %d", key, tc.fallback, tc.value, got, tc.want)
			}

			logged := buf.String()
			if tc.wantWarnSub == "" {
				if strings.Contains(logged, "level=WARN") {
					t.Errorf("expected no warning, got log: %q", logged)
				}
			} else {
				if !strings.Contains(logged, "level=WARN") {
					t.Errorf("expected a WARN log containing %q, got: %q", tc.wantWarnSub, logged)
				}
				if !strings.Contains(logged, tc.wantWarnSub) {
					t.Errorf("expected log to contain %q, got: %q", tc.wantWarnSub, logged)
				}
			}
		})
	}
}

func TestAppend(t *testing.T) {
	ctx := context.Background()

	t.Run("append basic data", func(t *testing.T) {
		dsn := "test_append_basic.db"
		t.Cleanup(func() { os.Remove(dsn) })

		// Create table
		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_basic (id INTEGER, name VARCHAR, age INTEGER)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		// Prepare NDJSON data
		ndjson := `{"rv":[1,"Alice",30]}
{"rv":[2,"Bob",25]}
{"rv":[3,"Charlie",35]}`

		reader := strings.NewReader(ndjson)
		rowsAppended, bytesRead, err := Append(ctx, dsn, "test_append_basic", "main", "test_append_basic", reader)
		if err != nil {
			t.Fatalf("failed to append: %v", err)
		}

		if rowsAppended != 3 {
			t.Errorf("expected 3 rows appended, got %d", rowsAppended)
		}

		if bytesRead == 0 {
			t.Error("expected bytesRead > 0")
		}

		// Verify data was inserted
		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: "SELECT * FROM test_append_basic ORDER BY id",
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		if len(result) != 3 {
			t.Errorf("expected 3 rows in table, got %d", len(result))
		}

		if result[0]["name"] != "Alice" {
			t.Errorf("expected first row name=Alice, got %v", result[0]["name"])
		}
	})

	t.Run("append DECIMAL from JSON numbers and strings", func(t *testing.T) {
		dsn := "test_append_decimal.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_decimal (id INTEGER, amount DECIMAL(10,2))`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ndjson := `{"rv":[1,19.99]}
{"rv":[2,7043955]}
{"rv":[3,"19.99"]}`

		if _, _, err := Append(ctx, dsn, "test_append_decimal", "main", "test_append_decimal", strings.NewReader(ndjson)); err != nil {
			t.Fatalf("failed to append: %v", err)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: "SELECT amount::VARCHAR AS amount FROM test_append_decimal ORDER BY id",
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		want := []string{"19.99", "7043955.00", "19.99"}
		if len(result) != len(want) {
			t.Fatalf("expected %d rows, got %d", len(want), len(result))
		}
		for i, w := range want {
			if result[i]["amount"] != w {
				t.Errorf("row %d: expected amount=%s, got %v", i+1, w, result[i]["amount"])
			}
		}
	})

	t.Run("append DECIMAL lists and arrays", func(t *testing.T) {
		dsn := "test_append_decimal_array.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_decimal_array (id INTEGER, amounts DECIMAL(10,2)[], fixed DECIMAL(4,2)[3])`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ndjson := `{"rv":[1,[19.99,7043955,null],[1.5,2.25,3]]}
{"rv":[2,["19.99","-0.5"],["1.5","2.25","3"]]}
{"rv":[3,null,null]}`

		if _, _, err := Append(ctx, dsn, "test_append_decimal_array", "main", "test_append_decimal_array", strings.NewReader(ndjson)); err != nil {
			t.Fatalf("failed to append: %v", err)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: "SELECT amounts::VARCHAR AS amounts, fixed::VARCHAR AS fixed FROM test_append_decimal_array ORDER BY id",
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		want := []struct {
			amounts any
			fixed   any
		}{
			{"[19.99, 7043955.00, NULL]", "[1.50, 2.25, 3.00]"},
			{"[19.99, -0.50]", "[1.50, 2.25, 3.00]"},
			{nil, nil},
		}
		if len(result) != len(want) {
			t.Fatalf("expected %d rows, got %d", len(want), len(result))
		}
		for i, w := range want {
			if result[i]["amounts"] != w.amounts {
				t.Errorf("row %d: expected amounts=%v, got %v", i+1, w.amounts, result[i]["amounts"])
			}
			if result[i]["fixed"] != w.fixed {
				t.Errorf("row %d: expected fixed=%v, got %v", i+1, w.fixed, result[i]["fixed"])
			}
		}
	})

	t.Run("append with empty lines", func(t *testing.T) {
		dsn := "test_append_empty_lines.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_empty_lines (id INTEGER, value VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ndjson := `{"rv":[1,"a"]}

{"rv":[2,"b"]}


{"rv":[3,"c"]}`

		reader := strings.NewReader(ndjson)
		rowsAppended, _, err := Append(ctx, dsn, "test_append_empty_lines", "main", "test_append_empty_lines", reader)
		if err != nil {
			t.Fatalf("failed to append: %v", err)
		}

		if rowsAppended != 3 {
			t.Errorf("expected 3 rows appended (empty lines should be skipped), got %d", rowsAppended)
		}
	})

	t.Run("append UUID", func(t *testing.T) {
		dsn := "test_append_uuid.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_uuid (id UUID)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		rowsAppended, _, err := Append(ctx, dsn, "test_append_uuid", "main", "test_append_uuid", strings.NewReader(`{"rv":["e7082e96-7190-4cc3-8ab4-bd27f1269f08"]}`))
		if err != nil {
			t.Fatalf("failed to append UUID: %v", err)
		}
		if rowsAppended != 1 {
			t.Fatalf("expected one appended row, got %d", rowsAppended)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{Query: "SELECT typeof(id) AS type, id::VARCHAR AS id FROM test_append_uuid"})
		if err != nil {
			t.Fatalf("failed to query UUID: %v", err)
		}
		if len(result) != 1 || result[0]["type"] != "UUID" || result[0]["id"] != "e7082e96-7190-4cc3-8ab4-bd27f1269f08" {
			t.Fatalf("unexpected UUID rows: %#v", result)
		}
	})

	t.Run("append UUID array", func(t *testing.T) {
		dsn := "test_append_uuid_array.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_uuid_array (ids UUID[])`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		rowsAppended, _, err := Append(ctx, dsn, "test_append_uuid_array", "main", "test_append_uuid_array", strings.NewReader(`{"rv":[["e7082e96-7190-4cc3-8ab4-bd27f1269f08",null,"6f1e3a5b-96c7-4963-8a4c-507af178957e"]]}`))
		if err != nil {
			t.Fatalf("failed to append UUID array: %v", err)
		}
		if rowsAppended != 1 {
			t.Fatalf("expected one appended row, got %d", rowsAppended)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{Query: "SELECT typeof(ids) AS type, ids[1]::VARCHAR AS first_id, ids[2] IS NULL AS second_id_is_null, ids[3]::VARCHAR AS third_id FROM test_append_uuid_array"})
		if err != nil {
			t.Fatalf("failed to query UUID array: %v", err)
		}
		if len(result) != 1 || result[0]["type"] != "UUID[]" || result[0]["first_id"] != "e7082e96-7190-4cc3-8ab4-bd27f1269f08" || result[0]["second_id_is_null"] != true || result[0]["third_id"] != "6f1e3a5b-96c7-4963-8a4c-507af178957e" {
			t.Fatalf("unexpected UUID array rows: %#v", result)
		}
	})

	t.Run("append with temporal types", func(t *testing.T) {
		dsn := "test_append_temporal.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_temporal (
				id INTEGER,
				event_date DATE,
				event_timestamp TIMESTAMP,
				event_time TIME
			)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ndjson := `{"rv":[1,"2024-03-15","2024-03-15T14:30:00","14:30:00"]}`

		reader := strings.NewReader(ndjson)
		rowsAppended, _, err := Append(ctx, dsn, "test_append_temporal", "main", "test_append_temporal", reader)
		if err != nil {
			t.Fatalf("failed to append temporal data: %v", err)
		}

		if rowsAppended != 1 {
			t.Errorf("expected 1 row appended, got %d", rowsAppended)
		}

		// Verify data
		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: "SELECT * FROM test_append_temporal",
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		if len(result) != 1 {
			t.Fatalf("expected 1 row, got %d", len(result))
		}

		if result[0]["id"] != int32(1) {
			t.Errorf("expected id=1, got %v", result[0]["id"])
		}
	})

	t.Run("append with NULL values", func(t *testing.T) {
		dsn := "test_append_nulls.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_nulls (id INTEGER, value VARCHAR, count INTEGER)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ndjson := `{"rv":[1,null,10]}
{"rv":[2,"test",null]}`

		reader := strings.NewReader(ndjson)
		rowsAppended, _, err := Append(ctx, dsn, "test_append_nulls", "main", "test_append_nulls", reader)
		if err != nil {
			t.Fatalf("failed to append: %v", err)
		}

		if rowsAppended != 2 {
			t.Errorf("expected 2 rows appended, got %d", rowsAppended)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: "SELECT * FROM test_append_nulls ORDER BY id",
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		if result[0]["value"] != nil {
			t.Errorf("expected NULL value, got %v", result[0]["value"])
		}

		if result[1]["count"] != nil {
			t.Errorf("expected NULL count, got %v", result[1]["count"])
		}
	})

	t.Run("append with boolean values", func(t *testing.T) {
		dsn := "test_append_boolean.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_boolean (id INTEGER, active BOOLEAN, verified BOOLEAN)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ndjson := `{"rv":[1,true,false]}
{"rv":[2,false,true]}`

		reader := strings.NewReader(ndjson)
		rowsAppended, _, err := Append(ctx, dsn, "test_append_boolean", "main", "test_append_boolean", reader)
		if err != nil {
			t.Fatalf("failed to append: %v", err)
		}

		if rowsAppended != 2 {
			t.Errorf("expected 2 rows appended, got %d", rowsAppended)
		}

		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: "SELECT * FROM test_append_boolean ORDER BY id",
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		if result[0]["active"] != true {
			t.Errorf("expected active=true, got %v", result[0]["active"])
		}

		if result[1]["verified"] != true {
			t.Errorf("expected verified=true, got %v", result[1]["verified"])
		}
	})

	t.Run("row exceeds scanner buffer", func(t *testing.T) {
		dsn := "test_append_scanner_overflow.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_scanner_overflow (id INTEGER, payload VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		// Temporarily shrink the scanner buffer so a short line exceeds it.
		orig := maxScannerBuffer
		maxScannerBuffer = 10
		t.Cleanup(func() { maxScannerBuffer = orig })

		// Row whose JSON line is longer than the 10-byte limit above.
		ndjson := `{"rv":[1,"this value is definitely longer than ten bytes"]}` + "\n"

		reader := strings.NewReader(ndjson)
		_, _, err = Append(ctx, dsn, "test_append_scanner_overflow", "main", "test_append_scanner_overflow", reader)
		if err == nil {
			t.Fatal("expected error for oversized row, got none")
		}
		if !strings.Contains(err.Error(), "exceeded the scanner buffer limit") {
			t.Errorf("expected sized error message, got: %v", err)
		}
		if !strings.Contains(err.Error(), "DUCKTAPE_SCANNER_BUFFER") {
			t.Errorf("expected DUCKTAPE_SCANNER_BUFFER hint in error, got: %v", err)
		}
	})

	t.Run("failed append commits nothing past its last flush", func(t *testing.T) {
		countRows := func(t *testing.T, dsn, table string) int64 {
			t.Helper()
			result, err := Query(ctx, dsn, ducktape.QueryRequest{Query: fmt.Sprintf("SELECT COUNT(*) AS n FROM %s", table)})
			if err != nil {
				t.Fatalf("failed to count rows: %v", err)
			}
			n, ok := result[0]["n"].(int64)
			if !ok {
				t.Fatalf("unexpected count %#v", result[0]["n"])
			}
			return n
		}
		createTable := func(t *testing.T, dsn, table string) {
			t.Helper()
			t.Cleanup(func() { os.Remove(dsn) })
			if _, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
				Statements: []ducktape.ExecuteStatement{{Query: fmt.Sprintf("CREATE TABLE %s (id INTEGER, name VARCHAR)", table)}},
			}); err != nil {
				t.Fatalf("failed to create table: %v", err)
			}
		}

		t.Run("bad row before any flush", func(t *testing.T) {
			dsn, table := "test_append_discard_bad_row.db", "test_append_discard_bad_row"
			createTable(t, dsn, table)

			ndjson := `{"rv":[1,"a"]}
{"rv":[2,"b"]}
{invalid json}`
			if _, _, err := Append(ctx, dsn, table, "main", table, strings.NewReader(ndjson)); err == nil {
				t.Fatal("expected an error for invalid JSON")
			}
			if n := countRows(t, dsn, table); n != 0 {
				t.Errorf("expected the unflushed rows to be discarded, got %d rows", n)
			}
		})

		t.Run("stream breaks after a flush", func(t *testing.T) {
			dsn, table := "test_append_discard_after_flush.db", "test_append_discard_after_flush"
			createTable(t, dsn, table)

			orig := flushInterval
			flushInterval = 2
			t.Cleanup(func() { flushInterval = orig })

			// Row 3 is still buffered when the body fails.
			body := io.MultiReader(
				strings.NewReader("{\"rv\":[1,\"a\"]}\n{\"rv\":[2,\"b\"]}\n{\"rv\":[3,\"c\"]}\n"),
				iotest.ErrReader(errors.New("client went away")),
			)
			if _, _, err := Append(ctx, dsn, table, "main", table, body); err == nil {
				t.Fatal("expected an error for the broken stream")
			}
			if n := countRows(t, dsn, table); n != 2 {
				t.Errorf("expected only the 2 flushed rows, got %d rows", n)
			}
		})
	})

	t.Run("invalid JSON", func(t *testing.T) {
		dsn := "test_append_invalid.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_invalid (id INTEGER, name VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		ndjson := `{invalid json}`

		reader := strings.NewReader(ndjson)
		_, _, err = Append(ctx, dsn, "test_append_invalid", "main", "test_append_invalid", reader)
		if err == nil {
			t.Error("expected error for invalid JSON, got none")
		}
		if !strings.Contains(err.Error(), "unmarshal") {
			t.Errorf("expected unmarshal error, got: %v", err)
		}
	})

	t.Run("non-existent table", func(t *testing.T) {
		ndjson := `{"rv":[1,"test"]}`

		reader := strings.NewReader(ndjson)
		_, _, err := Append(ctx, "", "memory", "main", "non_existent_table", reader)
		if err == nil {
			t.Error("expected error for non-existent table, got none")
		}
	})

	t.Run("column count mismatch", func(t *testing.T) {
		dsn := "test_append_mismatch.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_mismatch (id INTEGER, name VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		// Provide 3 values for a 2-column table
		ndjson := `{"rv":[1,"test","extra"]}`

		reader := strings.NewReader(ndjson)
		_, _, err = Append(ctx, dsn, "test_append_mismatch", "main", "test_append_mismatch", reader)
		if err == nil {
			t.Error("expected error for column count mismatch, got none")
		}
		if !strings.Contains(err.Error(), "exceeds number of columns") {
			t.Errorf("expected column count error, got: %v", err)
		}
	})

	t.Run("empty input", func(t *testing.T) {
		dsn := "test_append_empty.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_empty (id INTEGER, name VARCHAR)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		reader := strings.NewReader("")
		rowsAppended, _, err := Append(ctx, dsn, "test_append_empty", "main", "test_append_empty", reader)
		if err != nil {
			t.Fatalf("failed to append empty data: %v", err)
		}

		if rowsAppended != 0 {
			t.Errorf("expected 0 rows appended, got %d", rowsAppended)
		}
	})

	t.Run("large batch", func(t *testing.T) {
		dsn := "test_append_large.db"
		t.Cleanup(func() { os.Remove(dsn) })

		_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
			Statements: []ducktape.ExecuteStatement{
				{Query: `CREATE TABLE test_append_large (id INTEGER, value DOUBLE)`},
			},
		})
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}

		// Generate 1000 rows
		var buf bytes.Buffer
		for i := 0; i < 1000; i++ {
			buf.WriteString(fmt.Sprintf(`{"rv":[%d,%d.5]}`, i, i*100))
			buf.WriteString("\n")
		}

		reader := bytes.NewReader(buf.Bytes())
		rowsAppended, bytesRead, err := Append(ctx, dsn, "test_append_large", "main", "test_append_large", reader)
		if err != nil {
			t.Fatalf("failed to append large batch: %v", err)
		}

		if rowsAppended != 1000 {
			t.Errorf("expected 1000 rows appended, got %d", rowsAppended)
		}

		if bytesRead == 0 {
			t.Error("expected bytesRead > 0")
		}

		// Verify count
		result, err := Query(ctx, dsn, ducktape.QueryRequest{
			Query: "SELECT COUNT(*) as count FROM test_append_large",
		})
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		count, ok := result[0]["count"].(int64)
		if !ok {
			t.Fatalf("expected count to be int64, got %T", result[0]["count"])
		}

		if count != 1000 {
			t.Errorf("expected 1000 rows in table, got %d", count)
		}
	})
}

func BenchmarkAppend(b *testing.B) {
	ctx := b.Context()
	dsn := "benchmark_append.db"
	databaseName := "benchmark_append"
	schemaName := "b"
	tableName := "benchmark_append"
	fullyQualifiedTableName := fmt.Sprintf("%s.%s.%s", databaseName, schemaName, tableName)
	b.Cleanup(func() { os.Remove(dsn) })

	_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{
			{Query: fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s; CREATE TABLE %s (id BIGINT, name VARCHAR);", schemaName, fullyQualifiedTableName)},
		},
	})
	if err != nil {
		b.Fatalf("failed to create table: %v", err)
	}

	mux := http.NewServeMux()

	RegisterApiRoutes(mux)
	RegisterHealthCheckRoutes(mux)

	h2cHandler := h2c.NewHandler(mux, &http2.Server{})

	go func() {
		http.ListenAndServe("0.0.0.0:58080", h2cHandler)
	}()

	client := ducktape.NewClient("http://localhost:58080")

	var rowIndex uint64

	streamIterator := func(yield func(ducktape.RowMessageResult) bool) {
		for b.Loop() {
			var rowValues []any
			rowValues = append(rowValues, rowIndex)
			rowValues = append(rowValues, "3457236795623875623478562348756234876587236587234")

			if !yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: rowValues}}) {
				return
			}
			rowIndex++
		}
	}

	client.Append(ctx, dsn, databaseName, schemaName, tableName, streamIterator, func(r ducktape.RowMessage) ([]byte, error) {
		return json.Marshal(r)
	}, func(r []byte) (*ducktape.AppendResponse, error) {
		var resp ducktape.AppendResponse
		if err := json.Unmarshal(r, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	})

}

// BenchmarkAppend_1KB_Local tests small row throughput to local database
// Simulates: transaction logs, event streams, small CDC records
func BenchmarkAppend_1KB_Local(b *testing.B) {
	ctx := b.Context()
	dsn := "benchmark_1kb_local.db"
	databaseName := "benchmark_1kb_local"
	schemaName := "main"
	tableName := "rows_1kb"
	fullyQualifiedTableName := fmt.Sprintf("%s.%s.%s", databaseName, schemaName, tableName)

	b.Cleanup(func() { os.Remove(dsn) })

	// Schema mimics typical production: id, timestamps, metadata, small payload
	_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{
			{Query: fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %s;
				CREATE TABLE %s (
					id BIGINT,
					created_at TIMESTAMP,
					user_id BIGINT,
					event_type VARCHAR,
					metadata VARCHAR,
					payload VARCHAR
				);`, schemaName, fullyQualifiedTableName)},
		},
	})
	if err != nil {
		b.Fatalf("failed to create table: %v", err)
	}

	mux := http.NewServeMux()
	RegisterApiRoutes(mux)
	RegisterHealthCheckRoutes(mux)
	h2cHandler := h2c.NewHandler(mux, &http2.Server{})

	go func() {
		http.ListenAndServe("0.0.0.0:58081", h2cHandler)
	}()

	client := ducktape.NewClient("http://localhost:58081")

	// Generate ~1KB per row (adjust string lengths to hit target)
	// 1KB = 1024 bytes, account for overhead, aim for ~900 bytes in payload
	payload := strings.Repeat("x", 900)

	var rowIndex uint64

	streamIterator := func(yield func(ducktape.RowMessageResult) bool) {
		for b.Loop() {
			rowValues := []any{
				rowIndex,
				"2024-11-15T10:30:00Z",
				rowIndex % 1000,
				"user_action",
				`{"source":"web","version":"1.0"}`,
				payload,
			}

			if !yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: rowValues}}) {
				return
			}
			rowIndex++
		}
	}

	client.Append(ctx, dsn, databaseName, schemaName, tableName, streamIterator,
		func(r ducktape.RowMessage) ([]byte, error) {
			return json.Marshal(r)
		},
		func(r []byte) (*ducktape.AppendResponse, error) {
			var resp ducktape.AppendResponse
			if err := json.Unmarshal(r, &resp); err != nil {
				return nil, err
			}
			return &resp, nil
		})
}

// BenchmarkAppend_64KB_Local tests large row throughput to local database
// Simulates: document storage, large JSON payloads, analytics data with wide schemas
func BenchmarkAppend_64KB_Local(b *testing.B) {
	ctx := b.Context()
	dsn := "benchmark_64kb_local.db"
	databaseName := "benchmark_64kb_local"
	schemaName := "main"
	tableName := "rows_64kb"
	fullyQualifiedTableName := fmt.Sprintf("%s.%s.%s", databaseName, schemaName, tableName)

	b.Cleanup(func() { os.Remove(dsn) })

	_, err := Execute(ctx, dsn, ducktape.ExecuteRequest{
		Statements: []ducktape.ExecuteStatement{
			{Query: fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %s;
				CREATE TABLE %s (
					id BIGINT,
					created_at TIMESTAMP,
					document_id VARCHAR,
					content TEXT,
					metadata JSON
				);`, schemaName, fullyQualifiedTableName)},
		},
	})
	if err != nil {
		b.Fatalf("failed to create table: %v", err)
	}

	mux := http.NewServeMux()
	RegisterApiRoutes(mux)
	RegisterHealthCheckRoutes(mux)
	h2cHandler := h2c.NewHandler(mux, &http2.Server{})

	go func() {
		http.ListenAndServe("0.0.0.0:58082", h2cHandler)
	}()

	client := ducktape.NewClient("http://localhost:58082")

	// Generate ~64KB per row (65,536 bytes)
	// Account for JSON overhead, aim for ~63KB in content
	largePayload := strings.Repeat("Lorem ipsum dolor sit amet, consectetur adipiscing elit. ", 1100) // ~63KB

	var rowIndex uint64

	streamIterator := func(yield func(ducktape.RowMessageResult) bool) {
		for b.Loop() {
			rowValues := []any{
				rowIndex,
				"2024-11-15T10:30:00Z",
				fmt.Sprintf("doc-%d", rowIndex),
				largePayload,
				`{"tags":["important","archived"],"version":2,"author":"system"}`,
			}

			if !yield(ducktape.RowMessageResult{Row: ducktape.RowMessage{Values: rowValues}}) {
				return
			}
			rowIndex++
		}
	}

	client.Append(ctx, dsn, databaseName, schemaName, tableName, streamIterator,
		func(r ducktape.RowMessage) ([]byte, error) {
			return json.Marshal(r)
		},
		func(r []byte) (*ducktape.AppendResponse, error) {
			var resp ducktape.AppendResponse
			if err := json.Unmarshal(r, &resp); err != nil {
				return nil, err
			}
			return &resp, nil
		})
}
