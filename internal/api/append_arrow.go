//go:build duckdb_arrow

package api

import (
	"context"
	"database/sql/driver"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/duckdb/duckdb-go/v2"

	"github.com/artie-labs/ducktape/internal/utils"
)

// arrowViewSeq numbers the temporary views Arrow streams are registered as.
var arrowViewSeq atomic.Uint64

// AppendArrow inserts the Arrow IPC stream in input (a schema, then record batches) into database.schema.table and
// returns the rows inserted and the bytes read.
//
// The stream is registered with DuckDB as an Arrow view and inserted with a single INSERT INTO ... SELECT, so DuckDB
// reads the record batches straight off input and converts them column by column, and the whole stream commits as one
// transaction: a failed append writes nothing, so it's safe to retry. That's also faster than committing every
// DUCKTAPE_FLUSH_BYTES like Append, since most of the time in a commit-per-flush append goes to the commits (see
// BENCHMARKS.md).
//
// The Arrow schema's fields must match the table's columns in number, order and name (case-insensitive). DuckDB casts
// each field to its column's type, so a string field can fill a JSON, TIMESTAMP or UUID column.
func AppendArrow(ctx context.Context, dsn string, database string, schema string, table string, input io.Reader) (rowsAppended int64, bytesRead uint64, err error) {
	connector, err := utils.NewConnector(ctx, dsn)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to start a SQL client for arrow append(%q): %w", "duckdb", err)
	}
	defer connector.Close()

	db := connector.GetDB()
	if err = db.Ping(); err != nil {
		return 0, 0, fmt.Errorf("failed to validate the DB connection for arrow append(%q): %w", "duckdb", err)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get a connection for arrow append(%q): %w", "duckdb", err)
	}
	defer conn.Close()

	columns, err := utils.GetColumnMetadata(ctx, conn, database, schema, table)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get column metadata for arrow append(%q): %w", "duckdb", err)
	}
	if len(columns) == 0 {
		return 0, 0, fmt.Errorf("table %s.%s.%s doesn't exist or has no columns", database, schema, table)
	}

	counter := &countingReader{r: input}
	reader, err := ipc.NewReader(counter)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to read the arrow IPC stream for database %s, schema %s, table %s: %w", database, schema, table, err)
	}
	defer reader.Release()

	if err := checkArrowSchema(reader.Schema(), columns); err != nil {
		return 0, 0, fmt.Errorf("arrow schema doesn't match table %s.%s.%s: %w", database, schema, table, err)
	}

	arrowAppendView := fmt.Sprintf("ducktape_append_arrow_%d", arrowViewSeq.Add(1))
	progress := &progressReader{ipcReader: reader, counter: counter, database: database, schema: schema, table: table}
	// List every column and select the whole view: selecting a subset of an Arrow view's columns can return another
	// column's data (duckdb/duckdb-go#24). DuckDB reads the stream once, so this one INSERT is its only reader.
	quotedColumns := make([]string, len(columns))
	for i, column := range columns {
		quotedColumns[i] = quoteIdentifier(column.Name)
	}
	query := fmt.Sprintf("INSERT INTO %s.%s.%s (%s) SELECT * FROM %s", quoteIdentifier(database), quoteIdentifier(schema), quoteIdentifier(table), strings.Join(quotedColumns, ", "), arrowAppendView)

	err = conn.Raw(func(driverConn any) error {
		arrowConn, err := duckdb.NewArrowFromConn(driverConn.(driver.Conn))
		if err != nil {
			return fmt.Errorf("failed to open the arrow interface: %w", err)
		}
		release, err := arrowConn.RegisterView(progress, arrowAppendView)
		if err != nil {
			return fmt.Errorf("failed to register the arrow stream: %w", err)
		}
		defer release()

		execer := driverConn.(driver.ExecerContext)
		// The view points at the stream release frees, so drop it before release runs.
		defer func() {
			if _, err := execer.ExecContext(context.Background(), "DROP VIEW IF EXISTS "+arrowAppendView, nil); err != nil {
				slog.Warn("failed to drop the arrow append view", slog.Any("err", err))
			}
		}()

		result, err := execer.ExecContext(ctx, query, nil)
		if err != nil {
			return err
		}
		rowsAppended, err = result.RowsAffected()
		return err
	})
	if err != nil {
		return 0, 0, fmt.Errorf("failed to insert arrow stream into database %s, schema %s, table %s: %w", database, schema, table, err)
	}
	return rowsAppended, counter.n, nil
}

// checkArrowSchema returns an error unless schema's fields match columns in number, order and name.
func checkArrowSchema(schema *arrow.Schema, columns []utils.ColumnMetadata) error {
	fields := schema.Fields()
	if len(fields) != len(columns) {
		return fmt.Errorf("the stream has %d fields but the table has %d columns", len(fields), len(columns))
	}
	for i, field := range fields {
		if !strings.EqualFold(field.Name, columns[i].Name) {
			return fmt.Errorf("field %d is %q but column %d is %q", i, field.Name, i, columns[i].Name)
		}
	}
	return nil
}

func quoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n uint64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += uint64(n)
	return n, err
}

// progressReader is the record reader DuckDB scans. It logs every DUCKTAPE_FLUSH_BYTES read, like Append logs its
// flushes, so a long append shows progress. DuckDB reads it from one thread at a time.
type progressReader struct {
	ipcReader *ipc.Reader
	counter   *countingReader

	database, schema, table string
	rowsRead                int64
	bytesAtLastLog          uint64
}

func (p *progressReader) Retain()               { p.ipcReader.Retain() }
func (p *progressReader) Release()              { p.ipcReader.Release() }
func (p *progressReader) Schema() *arrow.Schema { return p.ipcReader.Schema() }
func (p *progressReader) Err() error            { return p.ipcReader.Err() }

func (p *progressReader) RecordBatch() arrow.RecordBatch { return p.ipcReader.RecordBatch() }

// Deprecated: Use [progressReader.RecordBatch] instead.
func (p *progressReader) Record() arrow.RecordBatch { return p.ipcReader.RecordBatch() }

func (p *progressReader) Next() bool {
	if !p.ipcReader.Next() {
		return false
	}
	p.rowsRead += p.ipcReader.RecordBatch().NumRows()
	if bytesSinceLog := p.counter.n - p.bytesAtLastLog; bytesSinceLog >= uint64(flushBytesLimit) {
		slog.Info(fmt.Sprintf("arrow append progress for database %s, schema %s, table %s", p.database, p.schema, p.table), slog.Int64("rowsAppended", p.rowsRead), slog.Uint64("bytesRead", p.counter.n), slog.Uint64("bytesSinceFlush", bytesSinceLog))
		p.bytesAtLastLog = p.counter.n
	}
	return true
}
