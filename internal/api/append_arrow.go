package api

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/duckdb/duckdb-go/v2"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/utils"
)

var arrowViewSeq atomic.Uint64

// arrowIPCEOSMarker is the 8-byte Arrow IPC stream end-of-stream marker:
// continuation token (0xFFFFFFFF) followed by zero metadata length (0x00000000).
var arrowIPCEOSMarker = [8]byte{0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00}

type countingReader struct {
	r    io.Reader
	mu   sync.Mutex
	n    uint64
	tail [8]byte
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.mu.Lock()
		c.n += uint64(n)
		chunk := p[:n]
		if len(chunk) >= len(c.tail) {
			copy(c.tail[:], chunk[len(chunk)-len(c.tail):])
		} else {
			keep := len(c.tail) - len(chunk)
			copy(c.tail[:keep], c.tail[len(chunk):])
			copy(c.tail[keep:], chunk)
		}
		c.mu.Unlock()
	}
	return n, err
}

func (c *countingReader) bytesRead() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func (c *countingReader) hasEOSMarker() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n < uint64(len(arrowIPCEOSMarker)) {
		return false
	}
	return c.tail == arrowIPCEOSMarker
}

func handleAppendArrow(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	target, ok := parseDuckDBAppendTarget(w, r)
	if !ok {
		return
	}

	rowsAppended, bytesRead, err := AppendArrow(r.Context(), target.dsn, target.database, target.schema, target.table, r.Body)
	if err != nil {
		errMsg := err.Error()
		handleInternalServerErrorJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
		return
	}

	writeAppendResponse(w, rowsAppended)
	slog.Info(fmt.Sprintf("arrow append complete for table %s.%s.%s", target.database, target.schema, target.table), slog.Int64("totalRowsAppended", rowsAppended), slog.Uint64("totalBytesRead", bytesRead), slog.Duration("elapsed", time.Since(start)))
}

// AppendArrow streams an Arrow IPC stream from input into database.schema.table by registering the stream via DuckDB's
// Arrow C Stream Interface and inserting by column name inside a single transaction.
func AppendArrow(ctx context.Context, dsn string, database string, schema string, table string, input io.Reader) (int64, uint64, error) {
	cr := &countingReader{r: input}
	ipcReader, err := ipc.NewReader(cr)
	if err != nil {
		if errors.Is(err, io.EOF) {
			if cr.bytesRead() == 0 {
				return 0, 0, nil
			}
		}
		return 0, cr.bytesRead(), fmt.Errorf("failed to read arrow IPC stream for database %s, schema %s, table %s: %w", database, schema, table, err)
	}
	defer ipcReader.Release()

	connector, err := utils.NewConnector(ctx, dsn)
	if err != nil {
		return 0, cr.bytesRead(), fmt.Errorf("failed to start a SQL client for append-arrow(%q): %w", "duckdb", err)
	}
	defer connector.Close()

	db := connector.GetDB()
	if err = db.PingContext(ctx); err != nil {
		return 0, cr.bytesRead(), fmt.Errorf("failed to validate the DB connection for append-arrow(%q): %w", "duckdb", err)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, cr.bytesRead(), fmt.Errorf("failed to get a connection for append-arrow(%q): %w", "duckdb", err)
	}
	defer conn.Close()

	viewName := fmt.Sprintf("__ducktape_arrow_%d", arrowViewSeq.Add(1))
	var releaseView func()
	err = conn.Raw(func(driverConn any) error {
		ar, arErr := duckdb.NewArrowFromConn(driverConn.(driver.Conn))
		if arErr != nil {
			return arErr
		}
		var regErr error
		releaseView, regErr = ar.RegisterView(ipcReader, viewName)
		return regErr
	})
	if err != nil {
		return 0, cr.bytesRead(), fmt.Errorf("failed to register arrow view for database %s, schema %s, table %s: %w", database, schema, table, err)
	}
	defer releaseView()

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return 0, cr.bytesRead(), fmt.Errorf("failed to begin transaction for %s.%s.%s: %w", database, schema, table, err)
	}
	defer tx.Rollback()

	insertQuery := fmt.Sprintf(
		"INSERT INTO %s.%s.%s BY NAME SELECT * FROM %s",
		quoteIdentifier(database),
		quoteIdentifier(schema),
		quoteIdentifier(table),
		quoteIdentifier(viewName),
	)
	res, err := tx.ExecContext(ctx, insertQuery)
	if err != nil {
		if streamErr := ipcReader.Err(); streamErr != nil {
			return 0, cr.bytesRead(), fmt.Errorf("failed to insert arrow stream into %s.%s.%s (stream error: %v): %w", database, schema, table, streamErr, err)
		}
		return 0, cr.bytesRead(), fmt.Errorf("failed to insert arrow stream into %s.%s.%s: %w", database, schema, table, err)
	}
	if streamErr := ipcReader.Err(); streamErr != nil {
		return 0, cr.bytesRead(), fmt.Errorf("arrow IPC stream error while inserting into %s.%s.%s: %w", database, schema, table, streamErr)
	}

	// Reject unexpected trailing bytes (e.g. concatenated IPC streams) so data isn't silently dropped.
	var trail [1]byte
	if n, _ := cr.Read(trail[:]); n > 0 {
		return 0, cr.bytesRead(), fmt.Errorf("unexpected trailing bytes after arrow IPC stream end for %s.%s.%s: send a single continuous IPC stream", database, schema, table)
	}

	// arrow-go treats a clean EOF on a message boundary as a normal stream end, so require the 8-byte IPC EOS marker
	// before committing to prevent partial loads when a sender stops early or omits ipc.Writer.Close.
	if !cr.hasEOSMarker() {
		return 0, cr.bytesRead(), fmt.Errorf("incomplete arrow IPC stream for %s.%s.%s: missing end-of-stream marker", database, schema, table)
	}

	rowsAppended, err := res.RowsAffected()
	if err != nil {
		return 0, cr.bytesRead(), fmt.Errorf("failed to read rows affected for %s.%s.%s: %w", database, schema, table, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, cr.bytesRead(), fmt.Errorf("failed to commit arrow insert into %s.%s.%s: %w", database, schema, table, err)
	}
	return rowsAppended, cr.bytesRead(), nil
}

func quoteIdentifier(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}
