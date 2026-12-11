package api

import (
	"bufio"
	"cmp"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/utils"
	"github.com/duckdb/duckdb-go/v2"
)

// ErrTransactionIdleTimeout is returned when a transactional append stream stalls
// without sending data for longer than the configured IdleTimeout.
var ErrTransactionIdleTimeout = errors.New("append transaction idle timeout exceeded")

var (
	// flushInterval is the maximum number of rows the Appender buffers before flushing.
	// Tunable via DUCKTAPE_FLUSH_ROWS.
	flushInterval = envIntDefault("DUCKTAPE_FLUSH_ROWS", 100_000)

	// flushBytesLimit is the maximum payload size the Appender buffers before flushing.
	// Tunable via DUCKTAPE_FLUSH_BYTES. Larger values amortise round-trip cost to remote
	// destinations (e.g. MotherDuck) at the price of more in-process memory per stream.
	flushBytesLimit = envIntDefault("DUCKTAPE_FLUSH_BYTES", 32*1024*1024)

	// maxScannerBuffer caps the size of a single NDJSON line read by the bufio.Scanner.
	// Tunable via DUCKTAPE_SCANNER_BUFFER for tables with large text/blob columns.
	maxScannerBuffer = envIntDefault("DUCKTAPE_SCANNER_BUFFER", 4*1024*1024)

	// appendTransactionDefault controls whether Append wraps the request in an explicit
	// transaction by default. Default is false (each Appender.Flush commits on its own).
	// Tunable via DUCKTAPE_APPEND_TRANSACTION and overridable per request via
	// X-DuckDB-Append-Transaction.
	appendTransactionDefault = envBoolDefault("DUCKTAPE_APPEND_TRANSACTION", false)

	// appendTransactionIdleTimeoutDefault aborts and rolls back a transactional append
	// if the client stops sending bytes for this duration. Zero disables the idle timeout.
	// Tunable via DUCKTAPE_APPEND_TX_IDLE_TIMEOUT and X-DuckDB-Append-Transaction-Idle-Timeout.
	appendTransactionIdleTimeoutDefault = envDurationDefault("DUCKTAPE_APPEND_TX_IDLE_TIMEOUT", 30*time.Second)

	// appendTransactionMaxBytesDefault caps payload bytes per transaction before committing
	// and starting a fresh transaction (group-commit rotation) to bound WAL growth.
	// Zero disables the cap (single transaction for the entire request).
	// Tunable via DUCKTAPE_APPEND_TX_MAX_BYTES and X-DuckDB-Append-Transaction-Max-Bytes.
	appendTransactionMaxBytesDefault = envNonNegInt64Default("DUCKTAPE_APPEND_TX_MAX_BYTES", 256*1024*1024)

	// beforeCommitHook is an optional test-only hook invoked right before COMMIT.
	beforeCommitHook func() error
)

// AppendOptions configures per-request behavior for AppendWithOptions.
type AppendOptions struct {
	// UseTransaction wraps the append stream in explicit BEGIN/COMMIT transactions,
	// rolling back uncommitted flushes on failure, idle timeout, or context cancellation.
	UseTransaction bool

	// IdleTimeout aborts and rolls back an active append transaction if no bytes are
	// read from the stream for this duration. Ignored when UseTransaction is false.
	// Zero disables the idle timeout.
	IdleTimeout time.Duration

	// MaxTransactionBytes caps the payload bytes written inside a single transaction
	// before committing and starting a new transaction (bounding WAL growth at the
	// expense of single-batch atomicity above the cap). Ignored when UseTransaction
	// is false. Zero means unbounded.
	MaxTransactionBytes int64
}

func defaultAppendOptions() AppendOptions {
	return AppendOptions{
		UseTransaction:      appendTransactionDefault,
		IdleTimeout:         appendTransactionIdleTimeoutDefault,
		MaxTransactionBytes: appendTransactionMaxBytesDefault,
	}
}

func envBoolDefault(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		slog.Warn(fmt.Sprintf("Invalid value for environment variable %q: %q, using fallback %t", key, v, fallback))
		return fallback
	}
	return b
}

func envDurationDefault(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		slog.Warn(fmt.Sprintf("Invalid value for environment variable %q: %q, using fallback %s", key, v, fallback))
		return fallback
	}
	if d < 0 {
		slog.Warn(fmt.Sprintf("Negative value for environment variable %q: %q, using fallback %s", key, v, fallback))
		return fallback
	}
	return d
}

func envNonNegInt64Default(key string, fallback int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		slog.Warn(fmt.Sprintf("Invalid value for environment variable %q: %q, using fallback %d", key, v, fallback))
		return fallback
	}
	if n < 0 {
		slog.Warn(fmt.Sprintf("Negative value for environment variable %q: %q, using fallback %d", key, v, fallback))
		return fallback
	}
	return n
}

func envIntDefault(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		slog.Warn(fmt.Sprintf("Invalid value for environment variable %q: %q, using fallback %d", key, v, fallback))
		return fallback
	}
	if n <= 0 {
		slog.Warn(fmt.Sprintf("Non-positive value for environment variable %q: %q, using fallback %d", key, v, fallback))
		return fallback
	}
	return n
}

// idleTimeoutReader wraps an io.Reader and returns ErrTransactionIdleTimeout if no
// bytes arrive within timeout (or ctx.Err() if ctx is cancelled).
type idleTimeoutReader struct {
	ctx     context.Context
	timeout time.Duration
	chunks  chan readChunk
	buf     []byte
	done    chan struct{}
}

type readChunk struct {
	data []byte
	err  error
}

func newIdleTimeoutReader(ctx context.Context, r io.Reader, timeout time.Duration) *idleTimeoutReader {
	itr := &idleTimeoutReader{
		ctx:     ctx,
		timeout: timeout,
		chunks:  make(chan readChunk, 1),
		done:    make(chan struct{}),
	}
	go func() {
		defer close(itr.chunks)
		for {
			b := make([]byte, 32*1024)
			n, err := r.Read(b)
			var chunk readChunk
			if n > 0 {
				chunk.data = b[:n]
			}
			chunk.err = err
			select {
			case itr.chunks <- chunk:
			case <-itr.done:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return itr
}

func (r *idleTimeoutReader) Close() {
	select {
	case <-r.done:
	default:
		close(r.done)
	}
}

func (r *idleTimeoutReader) Read(p []byte) (int, error) {
	if len(r.buf) > 0 {
		n := copy(p, r.buf)
		r.buf = r.buf[n:]
		return n, nil
	}

	timer := time.NewTimer(r.timeout)
	defer timer.Stop()

	select {
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	case <-timer.C:
		return 0, fmt.Errorf("%w (%s)", ErrTransactionIdleTimeout, r.timeout)
	case chunk, ok := <-r.chunks:
		if !ok {
			return 0, io.EOF
		}
		if len(chunk.data) > 0 {
			n := copy(p, chunk.data)
			if n < len(chunk.data) {
				r.buf = chunk.data[n:]
			}
			// Deliver data first; if chunk.err is non-nil and all data fit, return err too.
			if len(r.buf) == 0 && chunk.err != nil {
				return n, chunk.err
			}
			return n, nil
		}
		if chunk.err != nil {
			return 0, chunk.err
		}
		return 0, nil
	}
}

func handleAppend(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if r.ProtoMajor != 2 {
		err := fmt.Errorf("HTTP/2 is required, got %s", r.Proto)
		errMsg := err.Error()
		handleBadRequestJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
		return
	}

	dsn := r.Header.Get(ducktape.DuckDBConnectionStringHeader)
	if dsn == "" {
		err := fmt.Errorf("%q header is required", ducktape.DuckDBConnectionStringHeader)
		errMsg := err.Error()
		handleBadRequestJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
		return
	}

	database := r.Header.Get(ducktape.DuckDBDatabaseHeader)
	if database == "" {
		err := fmt.Errorf("%q header is required", ducktape.DuckDBDatabaseHeader)
		errMsg := err.Error()
		handleBadRequestJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
		return
	}

	schema := cmp.Or(r.Header.Get(ducktape.DuckDBSchemaHeader), "main")

	table := r.Header.Get(ducktape.DuckDBTableHeader)
	if table == "" {
		err := fmt.Errorf("%q header is required", ducktape.DuckDBTableHeader)
		errMsg := err.Error()
		handleBadRequestJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
		return
	}

	opts := defaultAppendOptions()
	if rawTx := r.Header.Get(ducktape.DuckDBAppendTransactionHeader); rawTx != "" {
		parsed, err := strconv.ParseBool(rawTx)
		if err != nil {
			err := fmt.Errorf("invalid %q header value %q: must be a boolean", ducktape.DuckDBAppendTransactionHeader, rawTx)
			errMsg := err.Error()
			handleBadRequestJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
			return
		}
		opts.UseTransaction = parsed
	}
	if rawIdle := r.Header.Get(ducktape.DuckDBAppendTransactionIdleTimeoutHeader); rawIdle != "" {
		parsed, err := time.ParseDuration(rawIdle)
		if err != nil || parsed < 0 {
			err := fmt.Errorf("invalid %q header value %q: must be a non-negative duration", ducktape.DuckDBAppendTransactionIdleTimeoutHeader, rawIdle)
			errMsg := err.Error()
			handleBadRequestJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
			return
		}
		opts.IdleTimeout = parsed
	}
	if rawMaxBytes := r.Header.Get(ducktape.DuckDBAppendTransactionMaxBytesHeader); rawMaxBytes != "" {
		parsed, err := strconv.ParseInt(rawMaxBytes, 10, 64)
		if err != nil || parsed < 0 {
			err := fmt.Errorf("invalid %q header value %q: must be a non-negative integer", ducktape.DuckDBAppendTransactionMaxBytesHeader, rawMaxBytes)
			errMsg := err.Error()
			handleBadRequestJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
			return
		}
		opts.MaxTransactionBytes = parsed
	}

	ctx := r.Context()

	rowsAppended, bytesRead, err := AppendWithOptions(ctx, dsn, database, schema, table, r.Body, opts)
	if err != nil {
		errMsg := err.Error()
		handleInternalServerErrorJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
		return
	}

	// Return success response
	response := ducktape.AppendResponse{
		RowsAppended: rowsAppended,
	}
	body, err := json.Marshal(response)
	if err != nil {
		err := fmt.Errorf("failed to marshal response: %v", err)
		errMsg := err.Error()
		handleInternalServerErrorJSON(w, ducktape.AppendResponse{Error: &errMsg}, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(body)
	slog.Info(fmt.Sprintf("append complete for table %s.%s.%s", database, schema, table), slog.Int64("totalRowsAppended", rowsAppended), slog.Uint64("totalBytesRead", bytesRead), slog.Bool("useTransaction", opts.UseTransaction), slog.Duration("elapsed", time.Since(start)))
}

func Append(ctx context.Context, dsn string, database string, schema string, table string, input io.Reader) (rowsAppended int64, bytesRead uint64, err error) {
	return AppendWithOptions(ctx, dsn, database, schema, table, input, defaultAppendOptions())
}

func AppendWithOptions(ctx context.Context, dsn string, database string, schema string, table string, input io.Reader, opts AppendOptions) (rowsAppended int64, bytesRead uint64, err error) {
	connector, err := utils.NewConnector(ctx, dsn)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to start a SQL client for append(%q): %w", "duckdb", err)
	}
	defer connector.Close()

	db := connector.GetDB()

	if err = db.Ping(); err != nil {
		return 0, 0, fmt.Errorf("failed to validate the DB connection for append(%q): %w", "duckdb", err)
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get a connection for append(%q): %w", "duckdb", err)
	}
	defer conn.Close()

	columnMetadata, err := utils.GetColumnMetadata(ctx, conn, database, schema, table)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get column metadata for append(%q): %w", "duckdb", err)
	}

	var inTransaction bool
	if opts.UseTransaction {
		if _, err := conn.ExecContext(ctx, "BEGIN TRANSACTION"); err != nil {
			return 0, 0, fmt.Errorf("failed to begin transaction for append(%q): %w", "duckdb", err)
		}
		inTransaction = true
		// Registered before the appender defer so LIFO order clears/closes the appender
		// first, then rolls back the transaction (even if ctx was cancelled).
		defer func() {
			if inTransaction {
				rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				defer cancel()
				if _, rbErr := conn.ExecContext(rollbackCtx, "ROLLBACK"); rbErr != nil {
					slog.Warn("Failed to roll back transaction after a failed append", slog.Any("err", rbErr))
				}
			}
		}()
	}

	newAppender := func() (*duckdb.Appender, error) {
		var a *duckdb.Appender
		err := conn.Raw(func(driverConn any) error {
			var appErr error
			a, appErr = duckdb.NewAppender(driverConn.(driver.Conn), database, schema, table)
			return appErr
		})
		if err != nil {
			return nil, fmt.Errorf("failed to create an appender(%q): %w", "duckdb", err)
		}
		return a, nil
	}

	appender, err := newAppender()
	if err != nil {
		return 0, 0, err
	}
	var appenderClosed bool
	defer func() {
		if !appenderClosed && appender != nil {
			// Close would commit the unflushed rows, possibly after the caller has cleared the table to retry.
			if err := appender.Clear(); err != nil {
				slog.Warn("Failed to discard unflushed rows after a failed append", slog.Any("err", err))
			}
			appender.Close()
		}
	}()

	reader := input
	if opts.UseTransaction && opts.IdleTimeout > 0 {
		itr := newIdleTimeoutReader(ctx, input, opts.IdleTimeout)
		defer itr.Close()
		reader = itr
	}

	// Stream NDJSON from request body
	scanner := bufio.NewScanner(reader)
	// Per-line scanner buffer; tunable via DUCKTAPE_SCANNER_BUFFER for unusually wide rows.
	// Initial capacity is capped at maxScannerBuffer so the two values stay consistent.
	buf := make([]byte, 0, min(64*1024, maxScannerBuffer))
	scanner.Buffer(buf, maxScannerBuffer)
	var bytesSinceFlush uint64
	var bytesInTx uint64

	for scanner.Scan() {
		if opts.UseTransaction {
			if err := ctx.Err(); err != nil {
				return 0, 0, fmt.Errorf("append cancelled for database %s, schema %s, table %s: %w", database, schema, table, err)
			}
		}

		line := scanner.Bytes()
		if len(line) == 0 {
			continue // Skip empty lines
		}

		lineBytes := uint64(len(line))
		bytesRead += lineBytes
		bytesSinceFlush += lineBytes
		bytesInTx += lineBytes

		var rowMsg ducktape.RowMessage
		if err := json.Unmarshal(line, &rowMsg); err != nil {
			return 0, 0, fmt.Errorf("failed to unmarshal row message for database %s, schema %s, table %s: %w", database, schema, table, err)
		}

		values := make([]driver.Value, len(rowMsg.Values))
		for i, v := range rowMsg.Values {
			if i >= len(columnMetadata) {
				return 0, 0, fmt.Errorf("value index %d exceeds number of columns %d for database %s, schema %s, table %s", i, len(columnMetadata), database, schema, table)
			}
			convertedValue, err := utils.ConvertValue(v, columnMetadata[i])
			if err != nil {
				return 0, 0, fmt.Errorf("failed to convert value while appending for database %s, schema %s, table %s: %w", database, schema, table, err)
			}
			values[i] = convertedValue
		}

		if err := appender.AppendRow(values...); err != nil {
			return 0, 0, fmt.Errorf("failed to append row for database %s, schema %s, table %s: %w", database, schema, table, err)
		}

		rowsAppended++

		// If transaction size cap is enabled and reached, rotate the transaction
		// (close appender -> COMMIT -> BEGIN -> new appender) to bound WAL size.
		if opts.UseTransaction && opts.MaxTransactionBytes > 0 && bytesInTx >= uint64(opts.MaxTransactionBytes) {
			slog.Info(fmt.Sprintf("rotating transaction for database %s, schema %s, table %s", database, schema, table), slog.Int64("rowsAppended", rowsAppended), slog.Uint64("bytesInTx", bytesInTx))
			appenderClosed = true
			if err := appender.Close(); err != nil {
				return 0, 0, fmt.Errorf("failed to close appender during transaction rotation for database %s, schema %s, table %s: %w", database, schema, table, err)
			}
			if beforeCommitHook != nil {
				if err := beforeCommitHook(); err != nil {
					return 0, 0, err
				}
			}
			if err := ctx.Err(); err != nil {
				return 0, 0, fmt.Errorf("append cancelled before transaction rotation commit for database %s, schema %s, table %s: %w", database, schema, table, err)
			}
			if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
				return 0, 0, fmt.Errorf("failed to commit transaction during rotation for database %s, schema %s, table %s: %w", database, schema, table, err)
			}
			inTransaction = false
			bytesInTx = 0
			bytesSinceFlush = 0

			if _, err := conn.ExecContext(ctx, "BEGIN TRANSACTION"); err != nil {
				return 0, 0, fmt.Errorf("failed to begin next transaction during rotation for database %s, schema %s, table %s: %w", database, schema, table, err)
			}
			inTransaction = true
			appender, err = newAppender()
			if err != nil {
				return 0, 0, err
			}
			appenderClosed = false
			continue
		}

		// Flush if we've reached row limit OR bytes limit
		if rowsAppended%int64(flushInterval) == 0 || bytesSinceFlush >= uint64(flushBytesLimit) {
			slog.Info(fmt.Sprintf("flushing appender for database %s, schema %s, table %s", database, schema, table), slog.Int64("rowsAppended", rowsAppended), slog.Uint64("bytesRead", bytesRead), slog.Uint64("bytesSinceFlush", bytesSinceFlush))
			if err := appender.Flush(); err != nil {
				return 0, 0, fmt.Errorf("failed to flush appender for database %s, schema %s, table %s: %w", database, schema, table, err)
			}
			bytesSinceFlush = 0 // Reset counter after flush
		}
	}

	if err := scanner.Err(); err != nil && err != io.EOF {
		if errors.Is(err, bufio.ErrTooLong) {
			return 0, 0, fmt.Errorf(
				"failed to read request stream for database %s, schema %s, table %s: row %d exceeded the scanner buffer limit of %d bytes; set DUCKTAPE_SCANNER_BUFFER env var to a larger value",
				database, schema, table, rowsAppended+1, maxScannerBuffer,
			)
		}
		return 0, 0, fmt.Errorf("failed to read request stream for database %s, schema %s, table %s: %w", database, schema, table, err)
	}

	if opts.UseTransaction {
		if err := ctx.Err(); err != nil {
			return 0, 0, fmt.Errorf("append cancelled for database %s, schema %s, table %s: %w", database, schema, table, err)
		}
	}

	appenderClosed = true
	if err := appender.Close(); err != nil {
		return 0, 0, fmt.Errorf("failed to close appender for database %s, schema %s, table %s: %w", database, schema, table, err)
	}

	if opts.UseTransaction {
		if beforeCommitHook != nil {
			if err := beforeCommitHook(); err != nil {
				return 0, 0, err
			}
		}
		if err := ctx.Err(); err != nil {
			return 0, 0, fmt.Errorf("append cancelled before commit for database %s, schema %s, table %s: %w", database, schema, table, err)
		}
		if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
			return 0, 0, fmt.Errorf("failed to commit transaction for database %s, schema %s, table %s: %w", database, schema, table, err)
		}
		inTransaction = false
	}

	return rowsAppended, bytesRead, nil
}
