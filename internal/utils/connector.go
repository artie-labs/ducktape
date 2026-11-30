package utils

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"os"
	"log/slog"

	"github.com/duckdb/duckdb-go/v2"
)

// allowedDSNParams is the lowercase allowlist of DuckDB/MotherDuck DSN query
// parameters accepted by NewConnector across all connection paths.
var allowedDSNParams = map[string]struct{}{
	"motherduck_token":                      {},
	"motherduck_grpc_local_subchannel_pool": {},
	"custom_user_agent":                     {},
}

type Connector struct {
	connector *duckdb.Connector
	db        *sql.DB
}

func NewConnector(ctx context.Context, dsn string) (*Connector, error) {
	if strings.HasPrefix(dsn, "rcfile:") {
		rcFilePath := strings.TrimPrefix(dsn, "rcfile:")
		slog.Debug("using DUCKDBRC file", "path", rcFilePath)
		
		data, err := os.ReadFile(rcFilePath)
		if err != nil {
			return nil, fmt.Errorf("failed to read DUCKDBRC file %q: %w", rcFilePath, err)
		}
		rcFileData := string(data)

		c, err := duckdb.NewConnector(":memory:", func(execer driver.ExecerContext) error {
			_, err :=execer.ExecContext(ctx, rcFileData, nil)
			if err != nil {
				return err
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("failed to create connector: %w", err)
		}
		return &Connector{connector: c, db: sql.OpenDB(c)}, nil
		
	}
	
	target, params, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	tokens, hasToken := params["motherduck_token"]
	if !hasToken {
		sanitizedDSN := target
		if encoded := params.Encode(); encoded != "" {
			sanitizedDSN = fmt.Sprintf("%s?%s", target, encoded)
		}
		db, err := sql.Open("duckdb", sanitizedDSN)
		if err != nil {
			return nil, fmt.Errorf("failed to open duckdb: %w", err)
		}
		return &Connector{db: db}, nil
	} else if tokens[0] == "" {
		return nil, fmt.Errorf("motherduck_token is empty")
	} else {
		params.Del("motherduck_token")
	}

	targetDB := strings.TrimPrefix(target, "md:")

	var mdSettings []string
	for key := range params {
		if !strings.HasPrefix(key, "motherduck_") {
			continue
		}
		value := params.Get(key)
		params.Del(key)
		mdSettings = append(mdSettings, fmt.Sprintf("SET %s='%s'", key, escapeSQLString(value)))
	}
	sort.Strings(mdSettings)

	encodedParams := params.Encode()
	var inMemoryDSN string
	if encodedParams != "" {
		inMemoryDSN = fmt.Sprintf(":memory:?%s", encodedParams)
	} else {
		inMemoryDSN = ":memory:"
	}

	c, err := duckdb.NewConnector(inMemoryDSN, func(execer driver.ExecerContext) error {
		bootQueries := []string{
			`INSTALL motherduck`,
			`LOAD motherduck`,
			fmt.Sprintf("SET motherduck_token='%s'", escapeSQLString(tokens[0])),
		}
		bootQueries = append(bootQueries, mdSettings...)
		bootQueries = append(bootQueries, `ATTACH 'md:'`)
		if targetDB != "" {
			bootQueries = append(bootQueries, fmt.Sprintf("USE '%s'", escapeSQLString(targetDB)))
		}
		for _, query := range bootQueries {
			_, err := execer.ExecContext(ctx, query, nil)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create connector: %w", err)
	}
	return &Connector{connector: c, db: sql.OpenDB(c)}, nil
}

func escapeSQLString(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

func parseDSN(dsn string) (string, url.Values, error) {
	parts := strings.SplitN(dsn, "?", 2)
	if len(parts) != 2 {
		return dsn, url.Values{}, nil
	}

	rawParams, err := url.ParseQuery(parts[1])
	if err != nil {
		return "", nil, fmt.Errorf("invalid DSN query parameters: %w", err)
	}

	params := make(url.Values, len(rawParams))
	for key, values := range rawParams {
		lower := strings.ToLower(key)
		if _, ok := allowedDSNParams[lower]; !ok {
			return "", nil, fmt.Errorf("unsupported DSN parameter: %q", key)
		}
		if len(values) != 1 || params.Has(lower) {
			return "", nil, fmt.Errorf("duplicate DSN parameter: %q", key)
		}
		params.Set(lower, values[0])
	}
	return parts[0], params, nil
}

func (c *Connector) GetDB() *sql.DB {
	return c.db
}

func (c *Connector) Close() error {
	var err1, err2 error
	if c.db != nil {
		err := c.db.Close()
		if err != nil {
			err1 = fmt.Errorf("failed to close database: %w", err)
		}
	}
	if c.connector != nil {
		err := c.connector.Close()
		if err != nil {
			err2 = fmt.Errorf("failed to close connector: %w", err)
		}
	}
	return errors.Join(err1, err2)
}
