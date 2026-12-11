//go:build !duckdb_arrow

package api

import (
	"strings"
	"testing"
)

func TestAppendArrow_Unsupported(t *testing.T) {
	_, _, err := AppendArrow(t.Context(), "x.db", "x", "main", "t", strings.NewReader(""))
	if err == nil || !strings.Contains(err.Error(), "-tags duckdb_arrow") {
		t.Fatalf("expected an error naming the build tag, got %v", err)
	}
}
