package api

import (
	"errors"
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
