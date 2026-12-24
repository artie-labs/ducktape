package api

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
)

func TestGetRequestBody_MaxBytes(t *testing.T) {
	orig := maxRequestBodyBytes
	maxRequestBodyBytes = 64
	t.Cleanup(func() { maxRequestBodyBytes = orig })

	t.Run("within limit", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, ducktape.QueryRoute, strings.NewReader(`{"query":"SELECT 1"}`))

		got, err := getRequestBody[ducktape.QueryRequest](rec, req)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Query != "SELECT 1" {
			t.Fatalf("query = %q, want %q", got.Query, "SELECT 1")
		}
	})

	t.Run("exceeds limit returns 413", func(t *testing.T) {
		rec := httptest.NewRecorder()
		oversized := `{"query":"` + strings.Repeat("a", 128) + `"}`
		req := httptest.NewRequest(http.MethodPost, ducktape.QueryRoute, strings.NewReader(oversized))

		_, err := getRequestBody[ducktape.QueryRequest](rec, req)
		if err == nil {
			t.Fatal("expected error for oversized body, got nil")
		}
		var maxBytesErr *http.MaxBytesError
		if !errors.As(err, &maxBytesErr) {
			t.Fatalf("expected *http.MaxBytesError, got %T: %v", err, err)
		}

		errMsg := err.Error()
		handleBadRequestJSON(rec, ducktape.QueryResponse{Error: &errMsg}, err)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestEntityTooLarge)
		}
	})
}

func TestHandleInternalServerErrorJSON(t *testing.T) {
	var logs bytes.Buffer
	orig := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(orig) })

	check := func(t *testing.T, err error, wantStatus int, wantLevel string) {
		t.Helper()
		logs.Reset()
		rec := httptest.NewRecorder()
		errMsg := err.Error()
		handleInternalServerErrorJSON(rec, ducktape.ExecuteResponse{Error: &errMsg}, err)

		if rec.Code != wantStatus {
			t.Errorf("status = %d, want %d", rec.Code, wantStatus)
		}
		if !strings.Contains(logs.String(), "level="+wantLevel) {
			t.Errorf("logs = %q, want level %s", logs.String(), wantLevel)
		}
		// Clients read the error from the body, not the status.
		var got ducktape.ExecuteResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("failed to unmarshal the response: %v", err)
		}
		if got.Error == nil {
			t.Fatal("expected an error in the response body")
		}
		if *got.Error != errMsg {
			t.Errorf("error = %q, want %q", *got.Error, errMsg)
		}
	}

	t.Run("ended MotherDuck trial returns 402", func(t *testing.T) {
		motherDuckErr := errors.New("Invalid Error: Your MotherDuck trial has ended. For more info, please open: https://app.motherduck.com. An organization admin must select from Free, Lite, or Business plans to restore access. (request id: 'abc')")
		check(t, fmt.Errorf("failed to validate the DB connection for execute(%q): %w", "duckdb", motherDuckErr), http.StatusPaymentRequired, "WARN")
	})

	t.Run("other errors return 500", func(t *testing.T) {
		check(t, errors.New("failed to commit the transaction"), http.StatusInternalServerError, "ERROR")
	})
}
