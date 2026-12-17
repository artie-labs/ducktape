package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/api"
	"github.com/artie-labs/ducktape/internal/logging"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

const (
	defaultDrainDelay = 10 * time.Second
	shutdownTimeout   = 5 * time.Minute
	// No ReadTimeout/WriteTimeout: append requests are long-lived streams.
	readHeaderTimeout = 10 * time.Second
	idleTimeout       = 2 * time.Minute
)

func main() {
	var level slog.Level
	logLevelEnv := os.Getenv("DUCKTAPE_LOG")

	switch strings.ToLower(logLevelEnv) {
	case "debug", "d":
		level = slog.LevelDebug
	case "info", "i":
		level = slog.LevelInfo
	case "warn", "w", "warning":
		level = slog.LevelWarn
	case "error", "e":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	infoHandler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug, // Don't filter here, we'll filter in the custom handler
	})

	errorHandler := slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelDebug, // Don't filter here, we'll filter in the custom handler
	})

	logger := slog.New(&logging.SplitHandler{
		Level:        level,
		InfoHandler:  infoHandler,
		ErrorHandler: errorHandler,
	})
	slog.SetDefault(logger)

	mux := http.NewServeMux()

	api.RegisterApiRoutes(mux)
	api.RegisterHealthCheckRoutes(mux)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	api.SetDraining(false)
	requests := &runningRequests{}
	server := newServer("0.0.0.0:"+port, mux, requests)

	serverErrCh := make(chan error, 1)
	go func() {
		log.Printf("Starting server on port %s\n", port)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
		}
	}()

	signalContext, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-serverErrCh:
		log.Fatal(err)
	case <-signalContext.Done():
	}

	drainDelay := 0 * time.Second
	if drainDelayEnv := os.Getenv("DUCKTAPE_DRAIN_DELAY"); drainDelayEnv != "" {
		parsedDrainDelay, err := time.ParseDuration(drainDelayEnv)
		if err != nil {
			log.Printf("Invalid DUCKTAPE_DRAIN_DELAY=%q, using %s", drainDelayEnv, defaultDrainDelay)
			drainDelay = defaultDrainDelay
		} else if parsedDrainDelay < 0 {
			log.Printf("Ignoring negative DUCKTAPE_DRAIN_DELAY=%q, using %s", drainDelayEnv, defaultDrainDelay)
			drainDelay = defaultDrainDelay
		} else {
			drainDelay = parsedDrainDelay
		}
	}

	api.SetDraining(true)
	if drainDelay > 0 {
		log.Printf("Received shutdown signal, entering drain period for %s", drainDelay)
		time.Sleep(drainDelay)
	}

	shutdownContext, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := shutdownServer(shutdownContext, server, requests); err != nil {
		log.Printf("Graceful shutdown failed: %v", err)
		if closeErr := server.Close(); closeErr != nil {
			log.Printf("Forced close failed: %v", closeErr)
		}
	}
}

const (
	streamWindow     = ducktape.RecommendedBufferSize * 4  // 4 MB
	connectionWindow = ducktape.RecommendedBufferSize * 16 // 16 MB
)

// newServer serves HTTP/1.1 and unencrypted HTTP/2. net/http serves clients that start in HTTP/2 itself, so on Shutdown
// it sends them GOAWAY and waits for their requests. h2c still handles the HTTP/1.1 "Upgrade: h2c" handshake, but it
// takes those connections over from the server, so requests tracks them for shutdown.
func newServer(addr string, handler http.Handler, requests *runningRequests) *http.Server {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	return &http.Server{
		Addr: addr,
		Handler: h2c.NewHandler(requests.track(handler), &http2.Server{
			MaxReadFrameSize:             ducktape.RecommendedBufferSize,
			MaxUploadBufferPerConnection: connectionWindow,
			MaxUploadBufferPerStream:     streamWindow,
			IdleTimeout:                  idleTimeout,
		}),
		Protocols: &protocols,
		HTTP2: &http.HTTP2Config{
			MaxReadFrameSize:              ducktape.RecommendedBufferSize,
			MaxReceiveBufferPerConnection: connectionWindow,
			MaxReceiveBufferPerStream:     streamWindow,
		},
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
	}
}

// shutdownServer stops the server and waits for the requests still running, including those on connections h2c took
// over, which server.Shutdown doesn't wait for.
func shutdownServer(ctx context.Context, server *http.Server, requests *runningRequests) error {
	if err := server.Shutdown(ctx); err != nil {
		return err
	}
	return requests.wait(ctx)
}

// runningRequests counts the requests in progress, so shutdown can wait for them.
type runningRequests struct {
	mu       sync.Mutex
	stopping bool
	wg       sync.WaitGroup
}

func (r *runningRequests) track(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		if r.stopping {
			r.mu.Unlock()
			http.Error(w, "ducktape is shutting down", http.StatusServiceUnavailable)
			return
		}
		r.wg.Add(1)
		r.mu.Unlock()
		defer r.wg.Done()
		next.ServeHTTP(w, req)
	})
}

// wait refuses new requests, then waits until the running ones finish or ctx ends.
func (r *runningRequests) wait(ctx context.Context) error {
	r.mu.Lock()
	r.stopping = true
	r.mu.Unlock()

	done := make(chan struct{})
	go func() {
		r.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("requests still running: %w", ctx.Err())
	}
}
