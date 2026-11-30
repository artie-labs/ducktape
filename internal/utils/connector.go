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
	"sync"

	"github.com/duckdb/duckdb-go/v2"
)

// allowedDSNParams is the lowercase allowlist of DuckDB/MotherDuck DSN query
// parameters accepted by NewConnector across all connection paths.
var allowedDSNParams = map[string]struct{}{
	"motherduck_token":                      {},
	"motherduck_grpc_local_subchannel_pool": {},
	"custom_user_agent":                     {},
}

var lockdownQueries = []string{
	`SET disabled_filesystems = 'LocalFileSystem'`,
	`SET allowed_paths = []`,
	`SET autoinstall_known_extensions = false`,
	`SET autoload_known_extensions = false`,
	`SET allow_community_extensions = false`,
	`SET lock_configuration = true`,
}

// fileLockdownQueries hardens file-backed DuckDB connections without disabling
// LocalFileSystem, which DuckDB still needs to commit WAL/database writes.
var fileLockdownQueries = []string{
	`SET allowed_directories = []`,
	`SET allowed_paths = []`,
	`SET enable_external_access = false`,
	`SET autoinstall_known_extensions = false`,
	`SET autoload_known_extensions = false`,
	`SET allow_community_extensions = false`,
	`SET lock_configuration = true`,
}

// ponytail: single mutex serializes microsecond-scale lockdown checks across
// concurrent connectors sharing duckdb-go's instance cache; switch to a
// per-path mutex map if high-concurrency cached-DSN churn ever shows contention.
var lockdownMu sync.Mutex

type Connector struct {
	connector *duckdb.Connector
	db        *sql.DB
}

func NewConnector(ctx context.Context, dsn string) (*Connector, error) {
	if strings.HasPrefix(dsn, "rcfile:") {
		return nil, fmt.Errorf("rcfile DSN is not supported")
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
		inMemory := isInMemoryTarget(target)
		var initOnce sync.Once
		var initErr error
		c, err := duckdb.NewConnector(sanitizedDSN, func(execer driver.ExecerContext) error {
			initOnce.Do(func() {
				initErr = applyLockdown(ctx, execer, inMemory)
			})
			return initErr
		})
		if err != nil {
			return nil, fmt.Errorf("failed to create connector: %w", err)
		}
		return &Connector{connector: c, db: sql.OpenDB(c)}, nil
	}
	if tokens[0] == "" {
		return nil, fmt.Errorf("motherduck_token is empty")
	}
	params.Del("motherduck_token")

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

	var initOnce sync.Once
	var initErr error
	c, err := duckdb.NewConnector(inMemoryDSN, func(execer driver.ExecerContext) error {
		initOnce.Do(func() {
			bootQueries := []string{
				`INSTALL motherduck`,
				`LOAD motherduck`,
				fmt.Sprintf("SET motherduck_token='%s'", escapeSQLString(tokens[0])),
			}
			bootQueries = append(bootQueries, mdSettings...)
			bootQueries = append(bootQueries, `ATTACH 'md:'`)
			bootQueries = append(bootQueries, lockdownQueries...)
			initErr = execQueries(ctx, execer, bootQueries)
		})
		if initErr != nil {
			return initErr
		}
		if targetDB != "" {
			if _, err := execer.ExecContext(ctx, fmt.Sprintf("USE '%s'", escapeSQLString(targetDB)), nil); err != nil {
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

func isInMemoryTarget(target string) bool {
	return target == "" || strings.HasPrefix(target, ":memory:")
}

func applyLockdown(ctx context.Context, execer driver.ExecerContext, inMemory bool) error {
	lockdownMu.Lock()
	defer lockdownMu.Unlock()

	if isConfigLocked(ctx, execer) {
		return nil
	}
	if inMemory {
		return execQueries(ctx, execer, lockdownQueries)
	}
	return execQueries(ctx, execer, fileLockdownQueries)
}

func isConfigLocked(ctx context.Context, execer driver.ExecerContext) bool {
	queryer, ok := execer.(driver.QueryerContext)
	if !ok {
		return false
	}
	rows, err := queryer.QueryContext(ctx, `SELECT COUNT(*) FROM duckdb_settings() WHERE name = 'lock_configuration' AND value = 'true'`, nil)
	if err != nil {
		return false
	}
	defer rows.Close()

	vals := make([]driver.Value, 1)
	if err := rows.Next(vals); err != nil {
		return false
	}
	count, ok := vals[0].(int64)
	return ok && count == 1
}

func execQueries(ctx context.Context, execer driver.ExecerContext, queries []string) error {
	for _, query := range queries {
		if _, err := execer.ExecContext(ctx, query, nil); err != nil {
			return err
		}
	}
	return nil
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
