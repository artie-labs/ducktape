package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
)

// bodyIdleTimeout caps how long ducktape waits for an append's client to send something. Without it, a client that goes
// silent without closing the stream holds the append's transaction open forever. 0 disables it.
// Tunable via DUCKTAPE_BODY_IDLE_TIMEOUT.
var bodyIdleTimeout = envDurationDefault("DUCKTAPE_BODY_IDLE_TIMEOUT", 5*time.Minute)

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

// pumpBody reads the request body on its own goroutine and hands it over through a pipe.
//
// DuckDB reads the body from inside its Arrow stream callback, where its interrupt can't reach a blocked read. Reading
// from a pipe instead means a cancelled request or a silent client can always end the read: the pipe is closed with the
// error. Only time spent waiting on the client counts towards bodyIdleTimeout, not time DuckDB spends not reading.
//
// The pump stops once the request ends, which net/http signals by cancelling the request context.
func pumpBody(r *http.Request) io.Reader {
	pr, pw := io.Pipe()
	ctx, timeout := r.Context(), bodyIdleTimeout
	context.AfterFunc(ctx, func() {
		pr.CloseWithError(context.Cause(ctx))
		r.Body.Close() // Unblocks a pump waiting on the client.
	})
	go func() {
		err := pump(pw, r.Body, timeout)
		if errors.Is(err, io.EOF) {
			err = nil
		}
		pw.CloseWithError(err)
	}()
	return pr
}

func pump(dst io.Writer, body io.ReadCloser, timeout time.Duration) error {
	var timer *time.Timer
	if timeout > 0 {
		timer = time.AfterFunc(timeout, func() { body.Close() })
		timer.Stop()
	}
	buf := make([]byte, ducktape.RecommendedBufferSize)
	for {
		if timer != nil {
			timer.Reset(timeout)
		}
		n, err := body.Read(buf)
		if timer != nil && !timer.Stop() {
			return fmt.Errorf("client sent no data for %s without ending the request body: %w", timeout, os.ErrDeadlineExceeded)
		}
		if n > 0 {
			if _, writeErr := dst.Write(buf[:n]); writeErr != nil {
				return writeErr
			}
		}
		if err != nil {
			return err
		}
	}
}
