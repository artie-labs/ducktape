package api

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"

	jsoniter "github.com/json-iterator/go"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
	"github.com/artie-labs/ducktape/internal/auth"
)

var json = jsoniter.ConfigCompatibleWithStandardLibrary
var draining atomic.Bool

// maxRequestBodyBytes caps JSON request bodies for /api/query and /api/execute.
// Tunable via DUCKTAPE_MAX_REQUEST_BODY_BYTES.
var maxRequestBodyBytes = envIntDefault("DUCKTAPE_MAX_REQUEST_BODY_BYTES", 16*1024*1024)

func SetDraining(v bool) {
	draining.Store(v)
}

func RegisterHealthCheckRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if draining.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusOK)
		w.Write([]byte("READY"))
	})
}

func RegisterApiRoutes(mux *http.ServeMux) {
	RegisterApiRoutesWithAuth(mux, auth.ConfigFromEnv())
}

func RegisterApiRoutesWithAuth(mux *http.ServeMux, authCfg auth.Config) {
	wrap := func(h http.HandlerFunc) http.Handler {
		return auth.Middleware(authCfg, h)
	}
	mux.Handle(fmt.Sprintf("POST %s", ducktape.ExecuteRoute), wrap(handleExecute))
	mux.Handle(fmt.Sprintf("POST %s", ducktape.QueryRoute), wrap(handleQuery))
	mux.Handle(fmt.Sprintf("POST %s", ducktape.AppendRoute), wrap(handleAppend))
	mux.Handle(fmt.Sprintf("POST %s", ducktape.AppendArrowRoute), wrap(handleAppendArrow))
	mux.Handle(fmt.Sprintf("POST %s", ducktape.ZerobusAppendArrowRoute), wrap(handleZerobusAppendArrow))
	mux.Handle(fmt.Sprintf("POST %s", ducktape.ZerobusCheckRoute), wrap(handleZerobusCheck))
	mux.Handle(fmt.Sprintf("GET %s", ducktape.PingRoute), wrap(handlePing))
}

func getRequestBody[T any](w http.ResponseWriter, r *http.Request) (T, error) {
	var request T
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(maxRequestBodyBytes)))
	if err != nil {
		var zero T
		return zero, fmt.Errorf("failed to read the request body: %w", err)
	}
	if err := json.Unmarshal(body, &request); err != nil {
		var zero T
		return zero, fmt.Errorf("failed to unmarshal the request: %w", err)
	}
	return request, nil
}

func handleBadRequestJSON[T any](w http.ResponseWriter, response T, err error) {
	status := http.StatusBadRequest
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		status = http.StatusRequestEntityTooLarge
	}
	slog.Error("returning bad request", slog.Any("error", err))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	body, marshalErr := json.Marshal(response)
	if marshalErr != nil {
		w.Write([]byte(err.Error()))
		return
	}
	w.Write(body)
}

// motherDuckTrialEndedMessage is how MotherDuck rejects every connection once an organization's trial expires.
const motherDuckTrialEndedMessage = "Your MotherDuck trial has ended"

// handleInternalServerErrorJSON returns a 500, or a 402 when the customer has to pick a MotherDuck plan. The 402 is
// logged as a warning because the ducktape monitor pages on error logs.
func handleInternalServerErrorJSON[T any](w http.ResponseWriter, response T, err error) {
	status := http.StatusInternalServerError
	if strings.Contains(err.Error(), motherDuckTrialEndedMessage) {
		status = http.StatusPaymentRequired
		slog.Warn("returning payment required", slog.Any("error", err))
	} else {
		slog.Error("returning internal server error", slog.Any("error", err))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	body, marshalErr := json.Marshal(response)
	if marshalErr != nil {
		w.Write([]byte(err.Error()))
		return
	}
	w.Write(body)
}
