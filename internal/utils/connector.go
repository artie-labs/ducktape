package utils

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/duckdb/duckdb-go/v2"
)

var allowedMotherDuckSettings = []string{
	"motherduck_grpc_local_subchannel_pool",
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
	`SET enable_external_access = false`,
	`SET autoinstall_known_extensions = false`,
	`SET autoload_known_extensions = false`,
	`SET allow_community_extensions = false`,
	`SET lock_configuration = true`,
}

type Connector struct {
	connector *duckdb.Connector
	db        *sql.DB
}

func NewConnector(ctx context.Context, dsn string) (*Connector, error) {
	if strings.HasPrefix(dsn, "rcfile:") {
		return nil, fmt.Errorf("rcfile DSN is not supported")
	}

	target, params := parseDSN(dsn)
	tokens, hasToken := params["motherduck_token"]
	if !hasToken {
		queries := fileLockdownQueries
		if isInMemoryDSN(dsn) {
			queries = lockdownQueries
		}
		var initOnce sync.Once
		var initErr error
		c, err := duckdb.NewConnector(dsn, func(execer driver.ExecerContext) error {
			initOnce.Do(func() {
				initErr = execQueries(ctx, execer, queries)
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
		if !slices.Contains(allowedMotherDuckSettings, key) {
			return nil, fmt.Errorf("unsupported motherduck setting: %q", key)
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

func isInMemoryDSN(dsn string) bool {
	if dsn == "" {
		return true
	}
	return strings.HasPrefix(dsn, ":memory:")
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

func parseDSN(dsn string) (string, url.Values) {
	empty := url.Values{}
	parts := strings.SplitN(dsn, "?", 2)
	if len(parts) != 2 {
		return "", empty
	}

	params, err := url.ParseQuery(parts[1])
	if err != nil {
		return "", empty
	}
	return parts[0], params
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
