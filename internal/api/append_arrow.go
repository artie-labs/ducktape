//go:build duckdb_arrow

package api

import (
	"context"
	"crypto/rand"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/memory/mallocator"
	"github.com/duckdb/duckdb-go/v2"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/utils"
)

var arrowViewSeq atomic.Uint64

type countingReader struct {
	r io.Reader
	n atomic.Uint64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.n.Add(uint64(n))
	}
	return n, err
}

// eosMessageReader distinguishes a real Arrow IPC end-of-stream marker (both modern 8-byte and legacy 4-byte forms,
// for which arrow-go returns bare io.EOF) from a stream cut off at a message boundary (wrapped io.EOF).
type eosMessageReader struct {
	ipc.MessageReader
	sawEOS atomic.Bool
}

func (r *eosMessageReader) Message() (*ipc.Message, error) {
	msg, err := r.MessageReader.Message()
	if err == io.EOF {
		r.sawEOS.Store(true)
	}
	return msg, err
}

func handleAppendArrow(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	target, ok := parseDuckDBAppendTarget(w, r)
	if !ok {
		return
	}

	rowsAppended, bytesRead, err := AppendArrow(r.Context(), target.dsn, target.database, target.schema, target.table, pumpBody(r))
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
	// Use C-heap memory for Arrow buffers exported across the C Stream Interface: Go's CGO rules forbid storing
	// Go heap pointers in C-allocated ArrowArray.buffers across CGO calls (panics under GOEXPERIMENT=cgocheck2),
	// and freeing each batch deterministically keeps streaming buffers off Go's GC heap.
	return appendArrow(ctx, dsn, database, schema, table, input, mallocator.NewMallocator())
}

func appendArrow(ctx context.Context, dsn string, database string, schema string, table string, input io.Reader, alloc memory.Allocator) (int64, uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, fmt.Errorf("context canceled before reading arrow IPC stream for %s.%s.%s: %w", database, schema, table, err)
	}

	cr := &countingReader{r: input}
	msgReader := &eosMessageReader{MessageReader: ipc.NewMessageReader(cr, ipc.WithAllocator(alloc))}
	ipcReader, err := ipc.NewReaderFromMessageReader(msgReader, ipc.WithAllocator(alloc))
	if err != nil {
		if errors.Is(err, io.EOF) {
			if cr.n.Load() == 0 {
				return 0, 0, nil
			}
		}
		return 0, cr.n.Load(), fmt.Errorf("failed to read arrow IPC stream for database %s, schema %s, table %s: %w", database, schema, table, err)
	}
	defer ipcReader.Release()

	connector, err := utils.NewConnector(ctx, dsn)
	if err != nil {
		return 0, cr.n.Load(), fmt.Errorf("failed to start a SQL client for append-arrow(%q): %w", "duckdb", err)
	}
	defer connector.Close()

	db := connector.GetDB()
	if err = db.PingContext(ctx); err != nil {
		return 0, cr.n.Load(), fmt.Errorf("failed to validate the DB connection for append-arrow(%q): %w", "duckdb", err)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, cr.n.Load(), fmt.Errorf("failed to get a connection for append-arrow(%q): %w", "duckdb", err)
	}
	defer conn.Close()

	viewName := nextArrowViewName()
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
		return 0, cr.n.Load(), fmt.Errorf("failed to register arrow view for database %s, schema %s, table %s: %w", database, schema, table, err)
	}
	defer releaseView()
	// duckdb_arrow_scan registers a persistent (non-temporary) view in the active database catalog holding a raw C
	// pointer to the ArrowArrayStream. Always drop it before releaseView frees the stream so we never leak zombie
	// views into the catalog or leave a dangling pointer reachable by future queries.
	defer func() {
		if _, dropErr := conn.ExecContext(context.Background(), fmt.Sprintf("DROP VIEW IF EXISTS %s", quoteIdentifier(viewName))); dropErr != nil {
			slog.Warn("failed to drop arrow scan view", slog.String("view", viewName), slog.Any("error", dropErr))
		}
	}()

	// Detach the transaction from ctx: on cancel, database/sql would otherwise roll back in the background and close
	// conn, so the DROP VIEW above would fail and leak the view. ctx still interrupts the insert, and is rechecked
	// before commit.
	tx, err := conn.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return 0, cr.n.Load(), fmt.Errorf("failed to begin transaction for %s.%s.%s: %w", database, schema, table, err)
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
			return 0, cr.n.Load(), fmt.Errorf("failed to insert arrow stream into %s.%s.%s (stream error: %v): %w", database, schema, table, streamErr, err)
		}
		return 0, cr.n.Load(), fmt.Errorf("failed to insert arrow stream into %s.%s.%s: %w", database, schema, table, err)
	}
	if streamErr := ipcReader.Err(); streamErr != nil {
		return 0, cr.n.Load(), fmt.Errorf("arrow IPC stream error while inserting into %s.%s.%s: %w", database, schema, table, streamErr)
	}

	// Reject unexpected trailing bytes (e.g. concatenated IPC streams) so data isn't silently dropped. Only commit once
	// the client has ended the request: one that went away may retry, and would append the same rows again.
	var trail [1]byte
	n, err := io.ReadFull(cr, trail[:])
	if n > 0 {
		return 0, cr.n.Load(), fmt.Errorf("unexpected trailing bytes after arrow IPC stream end for %s.%s.%s: send a single continuous IPC stream", database, schema, table)
	}
	if !errors.Is(err, io.EOF) {
		return 0, cr.n.Load(), fmt.Errorf("failed waiting for the request body to end for %s.%s.%s: %w", database, schema, table, err)
	}

	if !msgReader.sawEOS.Load() {
		return 0, cr.n.Load(), fmt.Errorf("incomplete arrow IPC stream for %s.%s.%s: missing end-of-stream marker", database, schema, table)
	}

	rowsAppended, err := res.RowsAffected()
	if err != nil {
		return 0, cr.n.Load(), fmt.Errorf("failed to read rows affected for %s.%s.%s: %w", database, schema, table, err)
	}
	if err := ctx.Err(); err != nil {
		return 0, cr.n.Load(), fmt.Errorf("context canceled before committing arrow insert into %s.%s.%s: %w", database, schema, table, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, cr.n.Load(), fmt.Errorf("failed to commit arrow insert into %s.%s.%s: %w", database, schema, table, err)
	}
	return rowsAppended, cr.n.Load(), nil
}

func nextArrowViewName() string {
	var randBytes [8]byte
	_, _ = rand.Read(randBytes[:])
	return fmt.Sprintf("__ducktape_arrow_%d_%s", arrowViewSeq.Add(1), hex.EncodeToString(randBytes[:]))
}

func quoteIdentifier(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}
