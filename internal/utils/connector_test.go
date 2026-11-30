package utils

import (
	"strings"
	"testing"
)

func TestParseDSN(t *testing.T) {
	t.Run("no query params", func(t *testing.T) {
		target, result, err := parseDSN("/path/to/db")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if target != "/path/to/db" {
			t.Errorf("target = %q, want %q", target, "/path/to/db")
		}
		if len(result) != 0 {
			t.Errorf("expected empty, got %v", result)
		}
	})

	t.Run("single param", func(t *testing.T) {
		target, result, err := parseDSN("/path/to/db?motherduck_token=abc123")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if target != "/path/to/db" {
			t.Errorf("target = %q, want %q", target, "/path/to/db")
		}
		if got := result.Get("motherduck_token"); got != "abc123" {
			t.Errorf("motherduck_token = %q, want %q", got, "abc123")
		}
	})

	t.Run("multiple allowed params", func(t *testing.T) {
		target, result, err := parseDSN("md:?motherduck_token=abc123&custom_user_agent=artie-transfer&motherduck_grpc_local_subchannel_pool=true")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if target != "md:" {
			t.Errorf("target = %q, want %q", target, "md:")
		}
		if got := result.Get("motherduck_token"); got != "abc123" {
			t.Errorf("motherduck_token = %q, want %q", got, "abc123")
		}
		if got := result.Get("custom_user_agent"); got != "artie-transfer" {
			t.Errorf("custom_user_agent = %q, want %q", got, "artie-transfer")
		}
		if got := result.Get("motherduck_grpc_local_subchannel_pool"); got != "true" {
			t.Errorf("motherduck_grpc_local_subchannel_pool = %q, want %q", got, "true")
		}
	})

	t.Run("case-insensitive normalization", func(t *testing.T) {
		target, result, err := parseDSN("md:?MotherDuck_Token=abc123&Custom_User_Agent=artie-transfer")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if target != "md:" {
			t.Errorf("target = %q, want %q", target, "md:")
		}
		if got := result.Get("motherduck_token"); got != "abc123" {
			t.Errorf("motherduck_token = %q, want %q", got, "abc123")
		}
		if got := result.Get("custom_user_agent"); got != "artie-transfer" {
			t.Errorf("custom_user_agent = %q, want %q", got, "artie-transfer")
		}
	})

	t.Run("empty query string", func(t *testing.T) {
		target, result, err := parseDSN("/path/to/db?")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if target != "/path/to/db" {
			t.Errorf("target = %q, want %q", target, "/path/to/db")
		}
		if len(result) != 0 {
			t.Errorf("expected empty, got %v", result)
		}
	})

	t.Run("disallowed param", func(t *testing.T) {
		_, _, err := parseDSN(":memory:?threads=4")
		if err == nil || !strings.Contains(err.Error(), "unsupported DSN parameter") {
			t.Fatalf("expected unsupported DSN parameter error, got %v", err)
		}
	})

	t.Run("malformed query string", func(t *testing.T) {
		_, _, err := parseDSN("/path/to/db?%zz=1")
		if err == nil || !strings.Contains(err.Error(), "invalid DSN query parameters") {
			t.Fatalf("expected invalid DSN query parameters error, got %v", err)
		}
	})

	t.Run("duplicate param", func(t *testing.T) {
		_, _, err := parseDSN("md:?motherduck_token=a&motherduck_token=b")
		if err == nil || !strings.Contains(err.Error(), "duplicate DSN parameter") {
			t.Fatalf("expected duplicate DSN parameter error, got %v", err)
		}
	})

	t.Run("case-variant duplicate param", func(t *testing.T) {
		_, _, err := parseDSN("md:?motherduck_token=a&MOTHERDUCK_TOKEN=b")
		if err == nil || !strings.Contains(err.Error(), "duplicate DSN parameter") {
			t.Fatalf("expected duplicate DSN parameter error, got %v", err)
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

func TestNewConnector_DSNParamAllowlist(t *testing.T) {
	rejected := []struct {
		name string
		dsn  string
		want string
	}{
		{
			name: "motherduck unlisted setting",
			dsn:  "md:?motherduck_token=fake&motherduck_unlisted_setting=1",
			want: "unsupported DSN parameter",
		},
		{
			name: "motherduck case-variant unlisted setting",
			dsn:  "md:?motherduck_token=fake&MotherDuck_Unlisted=1",
			want: "unsupported DSN parameter",
		},
		{
			name: "motherduck custom_extension_repository",
			dsn:  "md:?motherduck_token=fake&custom_extension_repository=https://evil.example",
			want: "unsupported DSN parameter",
		},
		{
			name: "motherduck allow_unsigned_extensions",
			dsn:  "md:?motherduck_token=fake&allow_unsigned_extensions=true",
			want: "unsupported DSN parameter",
		},
		{
			name: "file DSN allowed_directories",
			dsn:  "/tmp/test.db?allowed_directories=['/']",
			want: "unsupported DSN parameter",
		},
		{
			name: "file DSN temp_directory",
			dsn:  "/tmp/test.db?temp_directory=/",
			want: "unsupported DSN parameter",
		},
		{
			name: "file DSN lock_configuration",
			dsn:  "/tmp/test.db?lock_configuration=true",
			want: "unsupported DSN parameter",
		},
		{
			name: "malformed query string",
			dsn:  ":memory:?%zz=1",
			want: "invalid DSN query parameters",
		},
		{
			name: "duplicate case-variant key",
			dsn:  "md:?motherduck_token=a&MOTHERDUCK_TOKEN=b",
			want: "duplicate DSN parameter",
		},
	}

	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			connector, err := NewConnector(t.Context(), tc.dsn)
			if err == nil {
				connector.Close()
				t.Fatalf("expected error for DSN %q, got nil", tc.dsn)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %v", tc.want, err)
			}
		})
	}

	t.Run("allowed custom_user_agent on in-memory DSN", func(t *testing.T) {
		connector, err := NewConnector(t.Context(), ":memory:?Custom_User_Agent=artie-transfer")
		if err != nil {
			t.Fatalf("NewConnector failed: %v", err)
		}
		defer connector.Close()

		var ua string
		if err := connector.GetDB().QueryRowContext(t.Context(), `SELECT current_setting('custom_user_agent')`).Scan(&ua); err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if ua != "artie-transfer" {
			t.Fatalf("custom_user_agent = %q, want %q", ua, "artie-transfer")
		}
	})
}
