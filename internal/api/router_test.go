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

func TestInternalServerErrorLogging(t *testing.T) {
	const expired = "Invalid Error: Your MotherDuck trial has ended. For more info, please open: https://app.motherduck.com."
	for _, tc := range []struct {
		name      string
		err       error
		wantLevel string
		wantScope string
	}{
		{"expired trial", fmt.Errorf("failed to validate the DB connection for queries(%q): %w", "duckdb", errors.New(expired)), "WARN", "customer"},
		{"other connection failure", fmt.Errorf("failed to validate the DB connection for ping(%q): %w", "duckdb", errors.New("connection reset")), "ERROR", ""},
		{"query echoes trial message", fmt.Errorf("failed to query the DB: %w", errors.New(expired)), "ERROR", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			t.Cleanup(func() { slog.SetDefault(prev) })

			rec := httptest.NewRecorder()
			msg := tc.err.Error()
			handleInternalServerErrorJSON(rec, ducktape.QueryResponse{Error: &msg}, tc.err)

			var entry struct {
				Level, Error string
				Scope        string `json:"error_scope"`
			}
			if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
				t.Fatal(err)
			}
			if entry.Level != tc.wantLevel || entry.Scope != tc.wantScope || entry.Error != msg {
				t.Errorf("log = %s, want %s, scope %q and the original error", logs.String(), tc.wantLevel, tc.wantScope)
			}
			var resp ducktape.QueryResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatal(err)
			}
			if rec.Code != http.StatusInternalServerError || resp.Error == nil || *resp.Error != msg {
				t.Errorf("got %d %s, want 500 with the original error", rec.Code, rec.Body.String())
			}
		})
	}
}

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
