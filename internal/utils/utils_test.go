package utils

import (
	"bytes"
	"context"
	"database/sql"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/duckdb/duckdb-go/v2"
	_ "github.com/duckdb/duckdb-go/v2"
)

func equal(z, x *big.Int) bool {
	return z.Cmp(x) == 0
}

func TestRowsToObjects(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()

	t.Run("multiple rows with different data types", func(t *testing.T) {
		_, err := db.Exec(`
			CREATE TABLE test_rows (
				id INTEGER,
				name VARCHAR,
				age INTEGER,
				active BOOLEAN,
				created_at TIMESTAMP
			)
		`)
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}
		defer db.Exec("DROP TABLE test_rows")

		_, err = db.Exec(`
			INSERT INTO test_rows VALUES
				(1, 'Alice', 30, true, '2024-01-15 10:30:00'),
				(2, 'Bob', 25, false, '2024-02-20 14:45:00'),
				(3, 'Charlie', 35, true, '2024-03-10 09:15:00')
		`)
		if err != nil {
			t.Fatalf("failed to insert data: %v", err)
		}

		rows, err := db.Query("SELECT * FROM test_rows ORDER BY id")
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		objects, err := RowsToObjects(rows)
		if err != nil {
			t.Fatalf("RowsToObjects failed: %v", err)
		}

		if len(objects) != 3 {
			t.Errorf("expected 3 objects, got %d", len(objects))
		}

		if objects[0]["id"] != int32(1) {
			t.Errorf("expected id=1, got %v", objects[0]["id"])
		}
		if objects[0]["name"] != "Alice" {
			t.Errorf("expected name=Alice, got %v", objects[0]["name"])
		}
		if objects[0]["active"] != true {
			t.Errorf("expected active=true, got %v", objects[0]["active"])
		}

		if objects[1]["name"] != "Bob" {
			t.Errorf("expected name=Bob, got %v", objects[1]["name"])
		}
		if objects[1]["active"] != false {
			t.Errorf("expected active=false, got %v", objects[1]["active"])
		}
	})

	t.Run("empty result set", func(t *testing.T) {
		_, err := db.Exec(`CREATE TABLE test_empty (id INTEGER, name VARCHAR)`)
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}
		defer db.Exec("DROP TABLE test_empty")

		rows, err := db.Query("SELECT * FROM test_empty")
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		objects, err := RowsToObjects(rows)
		if err != nil {
			t.Fatalf("RowsToObjects failed: %v", err)
		}

		if len(objects) != 0 {
			t.Errorf("expected 0 objects, got %d", len(objects))
		}
	})

	t.Run("null values", func(t *testing.T) {
		_, err := db.Exec(`CREATE TABLE test_nulls (id INTEGER, name VARCHAR, age INTEGER)`)
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}
		defer db.Exec("DROP TABLE test_nulls")

		_, err = db.Exec(`INSERT INTO test_nulls VALUES (1, NULL, NULL)`)
		if err != nil {
			t.Fatalf("failed to insert data: %v", err)
		}

		rows, err := db.Query("SELECT * FROM test_nulls")
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		objects, err := RowsToObjects(rows)
		if err != nil {
			t.Fatalf("RowsToObjects failed: %v", err)
		}

		if len(objects) != 1 {
			t.Errorf("expected 1 object, got %d", len(objects))
		}

		if objects[0]["name"] != nil {
			t.Errorf("expected name=nil, got %v", objects[0]["name"])
		}
		if objects[0]["age"] != nil {
			t.Errorf("expected age=nil, got %v", objects[0]["age"])
		}
	})

	t.Run("single column", func(t *testing.T) {
		_, err := db.Exec(`CREATE TABLE test_single (value INTEGER)`)
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}
		defer db.Exec("DROP TABLE test_single")

		_, err = db.Exec(`INSERT INTO test_single VALUES (42), (100), (256)`)
		if err != nil {
			t.Fatalf("failed to insert data: %v", err)
		}

		rows, err := db.Query("SELECT * FROM test_single")
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		objects, err := RowsToObjects(rows)
		if err != nil {
			t.Fatalf("RowsToObjects failed: %v", err)
		}

		if len(objects) != 3 {
			t.Errorf("expected 3 objects, got %d", len(objects))
		}

		if objects[0]["value"] != int32(42) {
			t.Errorf("expected value=42, got %v", objects[0]["value"])
		}
	})
}

func TestGetColumnMetadata(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()

	ctx := context.Background()

	t.Run("table with multiple columns", func(t *testing.T) {
		_, err := db.Exec(`
			CREATE TABLE test_metadata (
				id BIGINT,
				name VARCHAR,
				email VARCHAR,
				age INTEGER,
				active BOOLEAN,
				created_at TIMESTAMP,
				birth_date DATE,
				login_time TIME
			)
		`)
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}
		defer db.Exec("DROP TABLE test_metadata")

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("failed to get connection: %v", err)
		}
		defer conn.Close()

		// Get column metadata (DuckDB uses 'memory' as the default database)
		columns, err := GetColumnMetadata(ctx, conn, "memory", "main", "test_metadata")
		if err != nil {
			t.Fatalf("GetColumnMetadata failed: %v", err)
		}

		if len(columns) != 8 {
			t.Errorf("expected 8 columns, got %d", len(columns))
		}

		expectedColumns := map[string]string{
			"id":         "BIGINT",
			"name":       "VARCHAR",
			"email":      "VARCHAR",
			"age":        "INTEGER",
			"active":     "BOOLEAN",
			"created_at": "TIMESTAMP",
			"birth_date": "DATE",
			"login_time": "TIME",
		}

		for _, col := range columns {
			expectedType, exists := expectedColumns[col.Name]
			if !exists {
				t.Errorf("unexpected column: %s", col.Name)
				continue
			}
			if col.Type != expectedType {
				t.Errorf("column %s: expected type %s, got %s", col.Name, expectedType, col.Type)
			}
		}

		// Verify order is maintained (should match creation order)
		expectedOrder := []string{"id", "name", "email", "age", "active", "created_at", "birth_date", "login_time"}
		for i, expectedName := range expectedOrder {
			if i >= len(columns) {
				break
			}
			if columns[i].Name != expectedName {
				t.Errorf("position %d: expected %s, got %s", i, expectedName, columns[i].Name)
			}
		}
	})

	t.Run("sql injection in identifiers is treated literally", func(t *testing.T) {
		_, err := db.Exec(`CREATE TABLE test_sqli (id INTEGER)`)
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}
		defer db.Exec("DROP TABLE test_sqli")

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("failed to get connection: %v", err)
		}
		defer conn.Close()

		columns, err := GetColumnMetadata(ctx, conn, "memory", "main", "' OR '1'='1")
		if err != nil {
			t.Fatalf("GetColumnMetadata returned error on quote-containing table name: %v", err)
		}
		if len(columns) != 0 {
			t.Fatalf("expected 0 columns for injected identifier, got %d", len(columns))
		}
	})

	t.Run("empty table", func(t *testing.T) {
		_, err := db.Exec(`CREATE TABLE test_empty_meta (id INTEGER)`)
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}
		defer db.Exec("DROP TABLE test_empty_meta")

		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("failed to get connection: %v", err)
		}
		defer conn.Close()

		columns, err := GetColumnMetadata(ctx, conn, "memory", "main", "test_empty_meta")
		if err != nil {
			t.Fatalf("GetColumnMetadata failed: %v", err)
		}

		if len(columns) != 1 {
			t.Errorf("expected 1 column, got %d", len(columns))
		}
	})

	t.Run("nonexistent table", func(t *testing.T) {
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("failed to get connection: %v", err)
		}
		defer conn.Close()

		columns, err := GetColumnMetadata(ctx, conn, "memory", "main", "nonexistent_table")
		if err != nil {
			t.Fatalf("GetColumnMetadata failed: %v", err)
		}

		if len(columns) != 0 {
			t.Errorf("expected 0 columns for non-existent table, got %d", len(columns))
		}
	})
}

func TestConvertValue(t *testing.T) {
	t.Run("UUID array conversion", func(t *testing.T) {
		metadata := ColumnMetadata{Name: "ids", Type: "UUID[]"}
		result, err := ConvertValue([]any{"e7082e96-7190-4cc3-8ab4-bd27f1269f08", nil}, metadata)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		values, ok := result.([]any)
		if !ok {
			t.Fatalf("expected []any, got %T", result)
		}
		if len(values) != 2 || values[0] == nil || values[1] != nil {
			t.Fatalf("unexpected UUID array values: %#v", values)
		}
	})

	t.Run("invalid UUID array item", func(t *testing.T) {
		metadata := ColumnMetadata{Name: "ids", Type: "UUID[]"}
		_, err := ConvertValue([]any{"not-a-uuid"}, metadata)
		if err == nil || !strings.Contains(err.Error(), "index 0") || !strings.Contains(err.Error(), `column "ids"`) {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("DATE type conversions", func(t *testing.T) {
		metadata := ColumnMetadata{Name: "test_date", Type: "DATE"}

		t.Run("RFC3339 format", func(t *testing.T) {
			result, err := ConvertValue("2024-01-15T10:30:00Z", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("RFC3339Nano format", func(t *testing.T) {
			result, err := ConvertValue("2024-01-15T10:30:00.123456789Z", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("ISO 8601 without timezone", func(t *testing.T) {
			result, err := ConvertValue("2024-01-15T10:30:00", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("date only", func(t *testing.T) {
			result, err := ConvertValue("2024-01-15", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("invalid format", func(t *testing.T) {
			_, err := ConvertValue("not-a-date", metadata)
			if err == nil {
				t.Error("expected error but got none")
			}
		})

		t.Run("nil value", func(t *testing.T) {
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result for nil input, got %v", result)
			}
		})
	})

	t.Run("TIMESTAMP type conversions", func(t *testing.T) {
		metadata := ColumnMetadata{Name: "test_timestamp", Type: "TIMESTAMP"}

		t.Run("RFC3339 format", func(t *testing.T) {
			result, err := ConvertValue("2024-01-15T10:30:00Z", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("RFC3339Nano format", func(t *testing.T) {
			result, err := ConvertValue("2024-01-15T10:30:00.123456789Z", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("standard timestamp format", func(t *testing.T) {
			result, err := ConvertValue("2024-01-15 10:30:00", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("ISO 8601 format", func(t *testing.T) {
			result, err := ConvertValue("2024-01-15T10:30:00", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("invalid format", func(t *testing.T) {
			_, err := ConvertValue("invalid-timestamp", metadata)
			if err == nil {
				t.Error("expected error but got none")
			}
		})

		t.Run("nil value", func(t *testing.T) {
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result for nil input, got %v", result)
			}
		})
	})

	t.Run("TIMESTAMP WITH TIME ZONE type conversions", func(t *testing.T) {
		metadata := ColumnMetadata{Name: "test_tstz", Type: "TIMESTAMP WITH TIME ZONE"}

		value := "2024-01-15T10:30:00Z"
		result, err := ConvertValue(value, metadata)
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}

		if _, ok := result.(time.Time); !ok {
			t.Errorf("expected time.Time, got %T", result)
		}
	})

	t.Run("TIME type conversions", func(t *testing.T) {
		metadata := ColumnMetadata{Name: "test_time", Type: "TIME"}

		t.Run("RFC3339 format", func(t *testing.T) {
			result, err := ConvertValue("2024-01-15T10:30:00Z", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("time with nanoseconds", func(t *testing.T) {
			result, err := ConvertValue("10:30:00.123456789", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("time only", func(t *testing.T) {
			result, err := ConvertValue("10:30:00", metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result == nil {
				t.Error("expected non-nil result for valid input")
			}
		})

		t.Run("invalid format", func(t *testing.T) {
			_, err := ConvertValue("invalid-time", metadata)
			if err == nil {
				t.Error("expected error but got none")
			}
		})

		t.Run("nil value", func(t *testing.T) {
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result for nil input, got %v", result)
			}
		})
	})

	t.Run("pass-through types", func(t *testing.T) {
		t.Run("BIGINT", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "BIGINT"}
			value := int64(12345)
			result, err := ConvertValue(value, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result != value {
				t.Errorf("expected %v, got %v", value, result)
			}
		})

		t.Run("INTEGER", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "INTEGER"}
			value := int32(42)
			result, err := ConvertValue(value, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result != value {
				t.Errorf("expected %v, got %v", value, result)
			}
		})

		t.Run("BOOLEAN", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "BOOLEAN"}
			value := true
			result, err := ConvertValue(value, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result != value {
				t.Errorf("expected %v, got %v", value, result)
			}
		})

		t.Run("VARCHAR", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "VARCHAR"}
			value := "hello world"
			result, err := ConvertValue(value, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result != value {
				t.Errorf("expected %v, got %v", value, result)
			}
		})

		t.Run("DOUBLE", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "DOUBLE"}
			value := 3.14159
			result, err := ConvertValue(value, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result != value {
				t.Errorf("expected %v, got %v", value, result)
			}
		})

		t.Run("REAL", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "REAL"}
			value := float32(2.718)
			result, err := ConvertValue(value, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			if result != value {
				t.Errorf("expected %v, got %v", value, result)
			}
		})

		t.Run("BLOB", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "BLOB"}
			value := []byte{0x01, 0x02, 0x03}
			result, err := ConvertValue(value, metadata)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			resultBytes, ok := result.([]byte)
			if !ok {
				t.Errorf("expected []byte, got %T", result)
			} else {
				if len(resultBytes) != len(value) {
					t.Errorf("expected length %d, got %d", len(value), len(resultBytes))
				} else {
					for i := range value {
						if resultBytes[i] != value[i] {
							t.Errorf("byte at index %d: expected %v, got %v", i, value[i], resultBytes[i])
						}
					}
				}
			}
		})
	})

	t.Run("nil values for all types", func(t *testing.T) {
		t.Run("DATE", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "DATE"}
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error for nil value: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result, got %v", result)
			}
		})

		t.Run("TIMESTAMP", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "TIMESTAMP"}
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error for nil value: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result, got %v", result)
			}
		})

		t.Run("TIMESTAMP WITH TIME ZONE", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "TIMESTAMP WITH TIME ZONE"}
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error for nil value: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result, got %v", result)
			}
		})

		t.Run("TIME", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "TIME"}
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error for nil value: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result, got %v", result)
			}
		})

		t.Run("BIGINT", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "BIGINT"}
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error for nil value: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result, got %v", result)
			}
		})

		t.Run("VARCHAR", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "VARCHAR"}
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error for nil value: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result, got %v", result)
			}
		})

		t.Run("BOOLEAN", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "test_col", Type: "BOOLEAN"}
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Errorf("unexpected error for nil value: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil result, got %v", result)
			}
		})
	})

	t.Run("non-string values for temporal types", func(t *testing.T) {
		// When a non-string value is passed to a temporal type, it should be returned as-is
		metadata := ColumnMetadata{Name: "test_date", Type: "DATE"}

		// Test with an integer
		result, err := ConvertValue(12345, metadata)
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if result != 12345 {
			t.Errorf("expected 12345, got %v", result)
		}

		// Test with a time.Time value (already correct type)
		now := time.Now()
		result, err = ConvertValue(now, metadata)
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if result != now {
			t.Errorf("expected %v, got %v", now, result)
		}
	})

	t.Run("DECIMAL type conversions", func(t *testing.T) {
		t.Run("basic decimal", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "price", Type: "DECIMAL(10,2)"}
			result, err := ConvertValue("123.45", metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d, ok := result.(duckdb.Decimal)
			if !ok {
				t.Fatalf("expected duckdb.Decimal, got %T", result)
			}
			if d.Width != 10 || d.Scale != 2 {
				t.Errorf("expected width=10, scale=2, got width=%d, scale=%d", d.Width, d.Scale)
			}
			if !equal(d.Value, big.NewInt(12345)) {
				t.Errorf("expected unscaled value 12345, got %s", d.Value.String())
			}
		})

		t.Run("integer string with scale", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "amount", Type: "DECIMAL(15,3)"}
			result, err := ConvertValue("42", metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d := result.(duckdb.Decimal)
			if !equal(d.Value, big.NewInt(42000)) {
				t.Errorf("expected unscaled value 42000, got %s", d.Value.String())
			}
		})

		t.Run("negative decimal", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "balance", Type: "DECIMAL(10,2)"}
			result, err := ConvertValue("-99.99", metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d := result.(duckdb.Decimal)
			if !equal(d.Value, big.NewInt(-9999)) {
				t.Errorf("expected unscaled value -9999, got %s", d.Value.String())
			}
		})

		t.Run("zero scale", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "count", Type: "NUMERIC(10,0)"}
			result, err := ConvertValue("12345", metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d := result.(duckdb.Decimal)
			if !equal(d.Value, big.NewInt(12345)) {
				t.Errorf("expected unscaled value 12345, got %s", d.Value.String())
			}
		})

		t.Run("high precision value", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "precise", Type: "DECIMAL(38,18)"}
			result, err := ConvertValue("12345678901234567890.123456789012345678", metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d := result.(duckdb.Decimal)
			expected, _ := new(big.Int).SetString("12345678901234567890123456789012345678", 10)
			if !equal(d.Value, expected) {
				t.Errorf("expected %s, got %s", expected.String(), d.Value.String())
			}
		})

		t.Run("fractional part shorter than scale", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(10,4)"}
			result, err := ConvertValue("1.5", metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d := result.(duckdb.Decimal)
			if !equal(d.Value, big.NewInt(15000)) {
				t.Errorf("expected unscaled value 15000, got %s", d.Value.String())
			}
		})

		t.Run("excess non-zero fractional digits returns error", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(10,2)"}
			_, err := ConvertValue("1.999", metadata)
			if err == nil {
				t.Error("expected error for fractional digits exceeding scale, but got none")
			}
		})

		t.Run("excess trailing zeros are allowed", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(10,2)"}
			result, err := ConvertValue("1.990", metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d := result.(duckdb.Decimal)
			if !equal(d.Value, big.NewInt(199)) {
				t.Errorf("expected unscaled value 199, got %s", d.Value.String())
			}
		})

		t.Run("zero scale with non-zero fractional digits returns error", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "count", Type: "NUMERIC(10,0)"}
			_, err := ConvertValue("12345.67", metadata)
			if err == nil {
				t.Error("expected error for fractional digits with scale 0, but got none")
			}
		})

		t.Run("zero scale with only zero fractional digits is allowed", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "count", Type: "NUMERIC(10,0)"}
			result, err := ConvertValue("12345.00", metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			d := result.(duckdb.Decimal)
			if !equal(d.Value, big.NewInt(12345)) {
				t.Errorf("expected unscaled value 12345, got %s", d.Value.String())
			}
		})

		t.Run("nil value", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(10,2)"}
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil, got %v", result)
			}
		})

		t.Run("numbers are scaled like strings", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(10,2)"}
			assertUnscaled := func(in any, want int64) {
				t.Helper()
				result, err := ConvertValue(in, metadata)
				if err != nil {
					t.Fatalf("%v: unexpected error: %v", in, err)
				}
				d, ok := result.(duckdb.Decimal)
				if !ok {
					t.Fatalf("%v: expected duckdb.Decimal, got %T", in, result)
				}
				if !equal(d.Value, big.NewInt(want)) {
					t.Errorf("%v: expected unscaled value %d, got %s", in, want, d.Value.String())
				}
			}
			{
				// fractional float
				assertUnscaled(float64(19.99), 1999)
			}
			{
				// whole float
				assertUnscaled(float64(7043955), 704395500)
			}
			{
				// negative float below one
				assertUnscaled(float64(-0.5), -50)
			}
			{
				// float that %g would print in exponent form
				assertUnscaled(float64(1e7), 1000000000)
			}
			{
				// int64
				assertUnscaled(int64(42), 4200)
			}
			{
				// uint64
				assertUnscaled(uint64(42), 4200)
			}
		})

		t.Run("number with excess fractional digits returns error", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(10,2)"}
			if _, err := ConvertValue(float64(1.999), metadata); err == nil {
				t.Error("expected error for fractional digits exceeding scale, but got none")
			}
		})

		t.Run("value wider than column returns error", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(4,2)"}
			{
				// number
				if _, err := ConvertValue(float64(400), metadata); err == nil {
					t.Error("expected error for 400 in DECIMAL(4,2), but got none")
				}
			}
			{
				// string
				if _, err := ConvertValue("-400", metadata); err == nil {
					t.Error("expected error for -400 in DECIMAL(4,2), but got none")
				}
			}
			{
				// widest value that fits
				if _, err := ConvertValue("-99.99", metadata); err != nil {
					t.Errorf("unexpected error for -99.99 in DECIMAL(4,2): %v", err)
				}
			}
		})

		t.Run("invalid string", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(10,2)"}
			_, err := ConvertValue("not-a-number", metadata)
			if err == nil {
				t.Error("expected error but got none")
			}
		})

		t.Run("invalid type missing parens", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL"}
			_, err := ConvertValue("123", metadata)
			if err == nil {
				t.Error("expected error but got none")
			}
		})

		t.Run("strings without digits return error", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(10,2)"}
			for _, in := range []string{"", " ", ".", "-", "+", "-."} {
				if _, err := ConvertValue(in, metadata); err == nil {
					t.Errorf("expected error for %q, but got none", in)
				}
			}
		})

		t.Run("leading or trailing dot is allowed", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "val", Type: "DECIMAL(10,2)"}
			for in, want := range map[string]int64{".5": 50, "-.5": -50, "5.": 500} {
				result, err := ConvertValue(in, metadata)
				if err != nil {
					t.Fatalf("%q: unexpected error: %v", in, err)
				}
				if d := result.(duckdb.Decimal); !equal(d.Value, big.NewInt(want)) {
					t.Errorf("%q: expected unscaled value %d, got %s", in, want, d.Value.String())
				}
			}
		})
	})

	t.Run("DECIMAL array conversions", func(t *testing.T) {
		assertUnscaledArray := func(t *testing.T, result any, want []any) {
			t.Helper()
			values, ok := result.([]any)
			if !ok {
				t.Fatalf("expected []any, got %T", result)
			}
			if len(values) != len(want) {
				t.Fatalf("expected %d values, got %d: %#v", len(want), len(values), values)
			}
			for i, w := range want {
				if w == nil {
					if values[i] != nil {
						t.Errorf("index %d: expected nil, got %#v", i, values[i])
					}
					continue
				}
				d, ok := values[i].(duckdb.Decimal)
				if !ok {
					t.Fatalf("index %d: expected duckdb.Decimal, got %T", i, values[i])
				}
				if !equal(d.Value, big.NewInt(w.(int64))) {
					t.Errorf("index %d: expected unscaled value %d, got %s", i, w, d.Value.String())
				}
			}
		}

		t.Run("list elements are scaled", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "prices", Type: "DECIMAL(10,2)[]"}
			result, err := ConvertValue([]any{float64(19.99), "5.5", int64(400), nil}, metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			assertUnscaledArray(t, result, []any{int64(1999), int64(550), int64(40000), nil})
		})

		t.Run("fixed-size array elements are scaled", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "prices", Type: "DECIMAL(4,2)[3]"}
			result, err := ConvertValue([]any{float64(1.5), float64(2.25), float64(3)}, metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			assertUnscaledArray(t, result, []any{int64(150), int64(225), int64(300)})
		})

		t.Run("NUMERIC list", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "prices", Type: "NUMERIC(10,2)[]"}
			result, err := ConvertValue([]any{float64(19.99)}, metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			assertUnscaledArray(t, result, []any{int64(1999)})
		})

		t.Run("nested list", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "prices", Type: "DECIMAL(10,2)[][]"}
			result, err := ConvertValue([]any{[]any{float64(19.99)}, nil}, metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			outer, ok := result.([]any)
			if !ok || len(outer) != 2 || outer[1] != nil {
				t.Fatalf("unexpected nested values: %#v", result)
			}
			assertUnscaledArray(t, outer[0], []any{int64(1999)})
		})

		t.Run("nil array", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "prices", Type: "DECIMAL(10,2)[]"}
			result, err := ConvertValue(nil, metadata)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if result != nil {
				t.Errorf("expected nil, got %v", result)
			}
		})

		t.Run("non-array value returns error", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "prices", Type: "DECIMAL(10,2)[]"}
			if _, err := ConvertValue(float64(19.99), metadata); err == nil {
				t.Error("expected error for scalar value in DECIMAL list column, but got none")
			}
		})

		t.Run("invalid element reports index and column", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "prices", Type: "DECIMAL(4,2)[]"}
			_, err := ConvertValue([]any{float64(1), float64(400)}, metadata)
			if err == nil || !strings.Contains(err.Error(), "index 1") || !strings.Contains(err.Error(), `column "prices"`) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	})

	t.Run("edge cases and error messages", func(t *testing.T) {
		t.Run("invalid date with column info in error", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "birth_date", Type: "DATE"}
			_, err := ConvertValue("not-a-date", metadata)
			if err == nil {
				t.Error("expected error but got none")
			} else if !strings.Contains(err.Error(), "birth_date") {
				t.Errorf("error message should contain %q, got: %v", "birth_date", err)
			}
		})

		t.Run("invalid timestamp with column info in error", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "created_at", Type: "TIMESTAMP"}
			_, err := ConvertValue("bad-timestamp", metadata)
			if err == nil {
				t.Error("expected error but got none")
			} else if !strings.Contains(err.Error(), "created_at") {
				t.Errorf("error message should contain %q, got: %v", "created_at", err)
			}
		})

		t.Run("invalid time with column info in error", func(t *testing.T) {
			metadata := ColumnMetadata{Name: "login_time", Type: "TIME"}
			_, err := ConvertValue("bad-time", metadata)
			if err == nil {
				t.Error("expected error but got none")
			} else if !strings.Contains(err.Error(), "login_time") {
				t.Errorf("error message should contain %q, got: %v", "login_time", err)
			}
		})
	})
}

func TestConvertValueRoundTrip(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()

	t.Run("temporal types round trip", func(t *testing.T) {
		_, err := db.Exec(`
			CREATE TABLE test_temporal (
				id INTEGER,
				event_date DATE,
				event_timestamp TIMESTAMP,
				event_time TIME
			)
		`)
		if err != nil {
			t.Fatalf("failed to create table: %v", err)
		}
		defer db.Exec("DROP TABLE test_temporal")

		dateStr := "2024-03-15"
		timestampStr := "2024-03-15T14:30:00"
		timeStr := "14:30:00"

		dateMetadata := ColumnMetadata{Name: "event_date", Type: "DATE"}
		timestampMetadata := ColumnMetadata{Name: "event_timestamp", Type: "TIMESTAMP"}
		timeMetadata := ColumnMetadata{Name: "event_time", Type: "TIME"}

		dateVal, err := ConvertValue(dateStr, dateMetadata)
		if err != nil {
			t.Fatalf("failed to convert date: %v", err)
		}

		timestampVal, err := ConvertValue(timestampStr, timestampMetadata)
		if err != nil {
			t.Fatalf("failed to convert timestamp: %v", err)
		}

		timeVal, err := ConvertValue(timeStr, timeMetadata)
		if err != nil {
			t.Fatalf("failed to convert time: %v", err)
		}

		_, err = db.Exec(
			"INSERT INTO test_temporal (id, event_date, event_timestamp, event_time) VALUES (?, ?, ?, ?)",
			1, dateVal, timestampVal, timeVal,
		)
		if err != nil {
			t.Fatalf("failed to insert: %v", err)
		}

		rows, err := db.Query("SELECT event_date, event_timestamp, event_time FROM test_temporal WHERE id = 1")
		if err != nil {
			t.Fatalf("failed to query: %v", err)
		}

		objects, err := RowsToObjects(rows)
		if err != nil {
			t.Fatalf("RowsToObjects failed: %v", err)
		}

		if len(objects) != 1 {
			t.Fatalf("expected 1 row, got %d", len(objects))
		}

		if objects[0]["event_date"] == nil {
			t.Error("event_date should not be nil")
		}

		if objects[0]["event_timestamp"] == nil {
			t.Error("event_timestamp should not be nil")
		}

		if objects[0]["event_time"] == nil {
			t.Error("event_time should not be nil")
		}
	})
}

func BenchmarkRowsToObjects(b *testing.B) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		b.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE bench_rows (
			id INTEGER,
			name VARCHAR,
			value DOUBLE,
			active BOOLEAN
		)
	`)
	if err != nil {
		b.Fatalf("failed to create table: %v", err)
	}
	defer db.Exec("DROP TABLE bench_rows")

	for i := 0; i < 1000; i++ {
		_, err = db.Exec("INSERT INTO bench_rows VALUES (?, ?, ?, ?)", i, "name"+string(rune(i)), float64(i)*1.5, i%2 == 0)
		if err != nil {
			b.Fatalf("failed to insert: %v", err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := db.Query("SELECT * FROM bench_rows")
		if err != nil {
			b.Fatalf("failed to query: %v", err)
		}

		_, err = RowsToObjects(rows)
		if err != nil {
			b.Fatalf("RowsToObjects failed: %v", err)
		}
	}
}

func BenchmarkConvertValue(b *testing.B) {
	tests := []struct {
		name     string
		metadata ColumnMetadata
		value    any
	}{
		{
			name:     "DATE",
			metadata: ColumnMetadata{Name: "test_date", Type: "DATE"},
			value:    "2024-03-15",
		},
		{
			name:     "TIMESTAMP",
			metadata: ColumnMetadata{Name: "test_timestamp", Type: "TIMESTAMP"},
			value:    "2024-03-15T14:30:00",
		},
		{
			name:     "TIME",
			metadata: ColumnMetadata{Name: "test_time", Type: "TIME"},
			value:    "14:30:00",
		},
		{
			name:     "INTEGER",
			metadata: ColumnMetadata{Name: "test_int", Type: "INTEGER"},
			value:    int32(42),
		},
		{
			name:     "VARCHAR",
			metadata: ColumnMetadata{Name: "test_varchar", Type: "VARCHAR"},
			value:    "hello world",
		},
	}

	for _, tt := range tests {
		b.Run(tt.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				_, err := ConvertValue(tt.value, tt.metadata)
				if err != nil {
					b.Fatalf("ConvertValue failed: %v", err)
				}
			}
		})
	}
}

func BenchmarkGetColumnMetadata(b *testing.B) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		b.Fatalf("failed to open database: %v", err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE bench_metadata (
			id BIGINT,
			name VARCHAR,
			email VARCHAR,
			age INTEGER,
			active BOOLEAN,
			created_at TIMESTAMP,
			birth_date DATE,
			login_time TIME
		)
	`)
	if err != nil {
		b.Fatalf("failed to create table: %v", err)
	}
	defer db.Exec("DROP TABLE bench_metadata")

	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		b.Fatalf("failed to get connection: %v", err)
	}
	defer conn.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := GetColumnMetadata(ctx, conn, "memory", "main", "bench_metadata")
		if err != nil {
			b.Fatalf("GetColumnMetadata failed: %v", err)
		}
	}
}

func TestConvertValueBlob(t *testing.T) {
	metadata := ColumnMetadata{Name: "payload", Type: "BLOB"}
	{
		// Valid base64 decodes to the raw bytes
		result, err := ConvertValue("3q0Avu8=", metadata)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !bytes.Equal(result.([]byte), []byte{0xde, 0xad, 0x00, 0xbe, 0xef}) {
			t.Fatalf("unexpected bytes: %#v", result)
		}
	}
	{
		// Empty string decodes to empty bytes
		result, err := ConvertValue("", metadata)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(result.([]byte)) != 0 {
			t.Fatalf("expected empty bytes, got %#v", result)
		}
	}
	{
		// Invalid base64 returns an error naming the column
		_, err := ConvertValue("not base64!", metadata)
		if err == nil {
			t.Fatal("expected error but got none")
		}
		if !strings.Contains(err.Error(), `"payload"`) {
			t.Fatalf("error should name the column, got: %v", err)
		}
	}
	{
		// Nil passes through
		result, err := ConvertValue(nil, metadata)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if result != nil {
			t.Fatalf("expected nil, got %#v", result)
		}
	}
	{
		// Existing []byte passes through untouched
		result, err := ConvertValue([]byte("aGk="), metadata)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !bytes.Equal(result.([]byte), []byte("aGk=")) {
			t.Fatalf("unexpected bytes: %#v", result)
		}
	}
}
