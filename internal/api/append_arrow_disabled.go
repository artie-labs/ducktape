//go:build !duckdb_arrow

package api

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
)

var errArrowDisabled = errors.New("arrow IPC append requires building with -tags duckdb_arrow")

func handleAppendArrow(w http.ResponseWriter, _ *http.Request) {
	errMsg := errArrowDisabled.Error()
	handleInternalServerErrorJSON(w, ducktape.AppendResponse{Error: &errMsg}, errArrowDisabled)
}

func AppendArrow(_ context.Context, _ string, _ string, _ string, _ string, _ io.Reader) (int64, uint64, error) {
	return 0, 0, errArrowDisabled
}
