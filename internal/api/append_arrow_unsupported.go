//go:build !duckdb_arrow

package api

import (
	"context"
	"errors"
	"io"
)

// AppendArrow needs duckdb-go's Arrow interface, which is only built with the duckdb_arrow build tag.
func AppendArrow(context.Context, string, string, string, string, io.Reader) (int64, uint64, error) {
	return 0, 0, errors.New("this ducktape was built without Arrow support: build it with -tags duckdb_arrow")
}
