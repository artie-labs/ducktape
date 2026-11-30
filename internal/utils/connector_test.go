package utils

import (
	"database/sql/driver"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/duckdb/duckdb-go/v2"
)

func TestParseDSN(t *testing.T) {
	t.Run("no query params", func(t *testing.T) {
		target, result := parseDSN("/path/to/db")
		if target != "" {
			t.Errorf("target = %q, want %q", target, "")
		}
		if len(result) != 0 {
			t.Errorf("expected empty, got %v", result)
		}
	})

	t.Run("single param", func(t *testing.T) {
		target, result := parseDSN("/path/to/db?motherduck_token=abc123")
		if target != "/path/to/db" {
			t.Errorf("target = %q, want %q", target, "/path/to/db")
		}
		if got := result.Get("motherduck_token"); got != "abc123" {
			t.Errorf("motherduck_token = %q, want %q", got, "abc123")
		}
	})

	t.Run("multiple params", func(t *testing.T) {
		target, result := parseDSN(":memory:?motherduck_token=abc123&threads=4")
		if target != ":memory:" {
			t.Errorf("target = %q, want %q", target, ":memory:")
		}
		if got := result.Get("motherduck_token"); got != "abc123" {
			t.Errorf("motherduck_token = %q, want %q", got, "abc123")
		}
		if got := result.Get("threads"); got != "4" {
			t.Errorf("threads = %q, want %q", got, "4")
		}
	})

	t.Run("empty query string", func(t *testing.T) {
		target, result := parseDSN("/path/to/db?")
		if target != "/path/to/db" {
			t.Errorf("target = %q, want %q", target, "/path/to/db")
		}
		if len(result) != 0 {
			t.Errorf("expected empty, got %v", result)
		}
	})
}

func TestEscapeSQLString(t *testing.T) {
	t.Run("no quotes", func(t *testing.T) {
		if got := escapeSQLString("no quotes"); got != "no quotes" {
			t.Errorf("got %q, want %q", got, "no quotes")
		}
	})

	t.Run("single quote", func(t *testing.T) {
		if got := escapeSQLString("it's"); got != "it''s" {
			t.Errorf("got %q, want %q", got, "it''s")
		}
	})

	t.Run("already escaped quotes", func(t *testing.T) {
		if got := escapeSQLString("a''b"); got != "a''''b" {
			t.Errorf("got %q, want %q", got, "a''''b")
		}
	})

	t.Run("only a quote", func(t *testing.T) {
		if got := escapeSQLString("'"); got != "''" {
			t.Errorf("got %q, want %q", got, "''")
		}
	})

	t.Run("empty string", func(t *testing.T) {
		if got := escapeSQLString(""); got != "" {
			t.Errorf("got %q, want %q", got, "")
		}
	})
}

func TestNewConnector_NoToken(t *testing.T) {
	connector, err := NewConnector(t.Context(), "")
	if err != nil {
		t.Fatalf("NewConnector(%q) returned error: %v", "", err)
	}
	defer connector.Close()

	if connector.GetDB() == nil {
		t.Fatal("expected non-nil *sql.DB")
	}
}

func TestNewConnector_TokenEscaping(t *testing.T) {
	connector, err := NewConnector(t.Context(), ":memory:?motherduck_token=abc'def")
	if err != nil {
		errMsg := err.Error()
		if strings.Contains(errMsg, "unterminated") || strings.Contains(errMsg, "syntax error") {
			t.Errorf("error message %q suggests SQL injection", errMsg)
		}
	} else {
		connector.Close()
	}
}

func TestNewConnector_RejectsRCFile(t *testing.T) {
	connector, err := NewConnector(t.Context(), "rcfile:/etc/passwd")
	if err == nil {
		connector.Close()
		t.Fatal("expected error for rcfile DSN, got nil")
	}
	if !strings.Contains(err.Error(), "rcfile") {
		t.Fatalf("expected rcfile error, got %v", err)
	}
}

func TestNewConnector_MotherDuckSettingsAllowlist(t *testing.T) {
	{
		connector, err := NewConnector(t.Context(), "md:?motherduck_token=fake&motherduck_unlisted_setting=1")
		if err == nil {
			connector.Close()
			t.Fatal("expected error for unsupported motherduck setting, got nil")
		}
		if !strings.Contains(err.Error(), "unsupported motherduck setting") {
			t.Fatalf("expected unsupported motherduck setting error, got %v", err)
		}
	}
	{
		connector, err := NewConnector(t.Context(), "md:?motherduck_token=fake&motherduck_grpc_local_subchannel_pool=true")
		if err != nil {
			if strings.Contains(err.Error(), "unsupported motherduck setting") {
				t.Fatalf("allowed setting was rejected: %v", err)
			}
		} else {
			connector.Close()
		}
	}
}

func TestNewConnector_InMemoryLockdown(t *testing.T) {
	connector, err := NewConnector(t.Context(), ":memory:")
	if err != nil {
		t.Fatalf("NewConnector(:memory:) failed: %v", err)
	}
	defer connector.Close()

	db := connector.GetDB()

	{
		// Normal in-memory SQL works under lockdown.
		if _, err := db.ExecContext(t.Context(), `CREATE TABLE items (id INTEGER, name VARCHAR)`); err != nil {
			t.Fatalf("CREATE TABLE failed: %v", err)
		}
		if _, err := db.ExecContext(t.Context(), `INSERT INTO items VALUES (1, 'alpha')`); err != nil {
			t.Fatalf("INSERT failed: %v", err)
		}
		var name string
		if err := db.QueryRowContext(t.Context(), `SELECT name FROM items WHERE id = 1`).Scan(&name); err != nil {
			t.Fatalf("SELECT failed: %v", err)
		}
		if name != "alpha" {
			t.Fatalf("expected 'alpha', got %q", name)
		}
	}

	{
		// DuckDB Appender works under lockdown.
		conn, err := db.Conn(t.Context())
		if err != nil {
			t.Fatalf("db.Conn failed: %v", err)
		}
		defer conn.Close()

		err = conn.Raw(func(driverConn any) error {
			dc, ok := driverConn.(driver.Conn)
			if !ok {
				t.Fatalf("expected driver.Conn, got %T", driverConn)
			}
			appender, err := duckdb.NewAppenderFromConn(dc, "", "items")
			if err != nil {
				return err
			}
			defer appender.Close()
			if err := appender.AppendRow(int32(2), "beta"); err != nil {
				return err
			}
			return appender.Flush()
		})
		if err != nil {
			t.Fatalf("appender failed under lockdown: %v", err)
		}

		var count int
		if err := db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
			t.Fatalf("COUNT failed: %v", err)
		}
		if count != 2 {
			t.Fatalf("expected 2 rows after append, got %d", count)
		}
	}

	{
		// Local filesystem reads fail under lockdown.
		var content string
		err := db.QueryRowContext(t.Context(), `SELECT read_text('/etc/passwd')`).Scan(&content)
		if err == nil {
			t.Fatal("expected read_text('/etc/passwd') to fail under lockdown")
		}
	}

	{
		// Extension installation fails under lockdown.
		_, err := db.ExecContext(t.Context(), `INSTALL httpfs`)
		if err == nil {
			t.Fatal("expected INSTALL httpfs to fail under lockdown")
		}
	}

	{
		// Re-enabling disabled filesystems fails because configuration is locked.
		_, err := db.ExecContext(t.Context(), `SET disabled_filesystems = ''`)
		if err == nil {
			t.Fatal("expected SET disabled_filesystems to fail under lock_configuration")
		}
	}
}

func TestNewConnector_FileDSNLockdown(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")

	connector, err := NewConnector(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("NewConnector(%q) failed: %v", dbPath, err)
	}
	defer connector.Close()

	db := connector.GetDB()

	// Normal SQL works on a file DSN under lockdown.
	if _, err := db.ExecContext(t.Context(), `CREATE TABLE items (id INTEGER, name VARCHAR)`); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}
	if _, err := db.ExecContext(t.Context(), `INSERT INTO items VALUES (1, 'alpha')`); err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}
	var name string
	if err := db.QueryRowContext(t.Context(), `SELECT name FROM items WHERE id = 1`).Scan(&name); err != nil {
		t.Fatalf("SELECT failed: %v", err)
	}
	if name != "alpha" {
		t.Fatalf("expected 'alpha', got %q", name)
	}

	// Local filesystem reads fail under lockdown.
	var content string
	if err := db.QueryRowContext(t.Context(), `SELECT read_text('/etc/passwd')`).Scan(&content); err == nil {
		t.Fatal("expected read_text('/etc/passwd') to fail under lockdown")
	}

	// Extension installation fails under lockdown.
	if _, err := db.ExecContext(t.Context(), `INSTALL httpfs`); err == nil {
		t.Fatal("expected INSTALL httpfs to fail under lockdown")
	}

	// Re-enabling external access fails because configuration is locked.
	if _, err := db.ExecContext(t.Context(), `SET enable_external_access = true`); err == nil {
		t.Fatal("expected SET enable_external_access to fail under lock_configuration")
	}

	// CHECKPOINT works on the open file DB under lockdown.
	if _, err := db.ExecContext(t.Context(), `CHECKPOINT`); err != nil {
		t.Fatalf("CHECKPOINT failed: %v", err)
	}
}

func TestNewConnector_FileDSNConcurrent(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "concurrent.db")

	c1, err := NewConnector(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("first NewConnector(%q) failed: %v", dbPath, err)
	}
	defer c1.Close()

	if _, err := c1.GetDB().ExecContext(t.Context(), `CREATE TABLE items (id INTEGER)`); err != nil {
		t.Fatalf("CREATE TABLE on c1 failed: %v", err)
	}

	// Overlapping connectors to the same file DSN share duckdb-go's instance cache
	// and must succeed without tripping over lock_configuration = true.
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c, err := NewConnector(t.Context(), dbPath)
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()

			var got int
			if err := c.GetDB().QueryRowContext(t.Context(), `SELECT ?`, id).Scan(&got); err != nil {
				errs <- err
				return
			}
			// Lockdown must remain enforced on the reused cached instance.
			var content string
			if err := c.GetDB().QueryRowContext(t.Context(), `SELECT read_text('/etc/passwd')`).Scan(&content); err == nil {
				errs <- fmt.Errorf("expected read_text('/etc/passwd') to fail on reused cached instance")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent connector failed: %v", err)
	}
}

func TestNewConnector_FileDSNParamBypassBlocked(t *testing.T) {
	{
		// DSN query params cannot pre-allow host directories or paths past lockdown.
		dbPath := filepath.Join(t.TempDir(), "allowed_paths.db") + "?allowed_paths=/etc/passwd"
		c, err := NewConnector(t.Context(), dbPath)
		if err == nil {
			defer c.Close()
			var content string
			if qErr := c.GetDB().QueryRowContext(t.Context(), `SELECT read_text('/etc/passwd')`).Scan(&content); qErr == nil {
				t.Fatal("expected read_text('/etc/passwd') to fail despite allowed_paths DSN param")
			}
		}
	}

	{
		// Pre-locking config via DSN param without lockdown settings must not bypass lockdown.
		dbPath := filepath.Join(t.TempDir(), "prelocked.db") + "?lock_configuration=true"
		c, err := NewConnector(t.Context(), dbPath)
		if err == nil {
			defer c.Close()
			var one int
			if qErr := c.GetDB().QueryRowContext(t.Context(), `SELECT 1`).Scan(&one); qErr == nil {
				t.Fatal("expected pre-locked file DSN without lockdown settings to fail")
			}
		}
	}
}
