package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMiddleware(t *testing.T) {
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	{
		// Unconfigured token with Required=false allows requests.
		h := Middleware(Config{Token: "", Required: false}, okHandler)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/execute", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	}

	{
		// Unconfigured token with Required=true fails closed.
		h := Middleware(Config{Token: "", Required: true}, okHandler)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/execute", nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401, got %d", rec.Code)
		}
	}

	{
		// Optional rollout mode (Token set, Required=false) allows missing Authorization header.
		h := Middleware(Config{Token: "test-secret", Required: false}, okHandler)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/execute", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	}

	{
		// Optional rollout mode rejects an invalid token when Authorization header is provided.
		h := Middleware(Config{Token: "test-secret", Required: false}, okHandler)
		req := httptest.NewRequest(http.MethodPost, "/execute", nil)
		req.Header.Set("Authorization", "Bearer wrong-secret")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401, got %d", rec.Code)
		}
	}

	{
		// Optional rollout mode accepts the matching bearer token.
		h := Middleware(Config{Token: "test-secret", Required: false}, okHandler)
		req := httptest.NewRequest(http.MethodPost, "/execute", nil)
		req.Header.Set("Authorization", "Bearer test-secret")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	}

	{
		// Required mode rejects missing Authorization header.
		h := Middleware(Config{Token: "test-secret", Required: true}, okHandler)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/execute", nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401, got %d", rec.Code)
		}
		if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
			t.Fatalf("expected WWW-Authenticate=Bearer, got %q", got)
		}
	}

	{
		// Required mode rejects non-Bearer scheme.
		h := Middleware(Config{Token: "test-secret", Required: true}, okHandler)
		req := httptest.NewRequest(http.MethodPost, "/execute", nil)
		req.Header.Set("Authorization", "Basic test-secret")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401, got %d", rec.Code)
		}
	}

	{
		// Required mode rejects mismatched token.
		h := Middleware(Config{Token: "test-secret", Required: true}, okHandler)
		req := httptest.NewRequest(http.MethodPost, "/execute", nil)
		req.Header.Set("Authorization", "Bearer wrong-secret")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401, got %d", rec.Code)
		}
	}

	{
		// Required mode accepts matching token.
		h := Middleware(Config{Token: "test-secret", Required: true}, okHandler)
		req := httptest.NewRequest(http.MethodPost, "/execute", nil)
		req.Header.Set("Authorization", "Bearer test-secret")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	}

	{
		// Required mode accepts matching token with case-insensitive Bearer scheme (RFC 7235).
		h := Middleware(Config{Token: "test-secret", Required: true}, okHandler)
		req := httptest.NewRequest(http.MethodPost, "/execute", nil)
		req.Header.Set("Authorization", "bearer test-secret")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	}
}

func TestConfigFromEnv(t *testing.T) {
	t.Run("trims token and parses TRUE", func(t *testing.T) {
		t.Setenv(EnvAuthToken, "  tok-123  ")
		t.Setenv(EnvAuthRequired, "TRUE")

		cfg := ConfigFromEnv()
		if cfg.Token != "tok-123" {
			t.Fatalf("expected trimmed token, got %q", cfg.Token)
		}
		if !cfg.Required {
			t.Fatal("expected Required=true")
		}
	})

	t.Run("parses numeric bool", func(t *testing.T) {
		t.Setenv(EnvAuthToken, "tok-123")
		t.Setenv(EnvAuthRequired, "1")

		cfg := ConfigFromEnv()
		if !cfg.Required {
			t.Fatal("expected Required=true for 1")
		}
	})

	t.Run("invalid bool defaults to false", func(t *testing.T) {
		t.Setenv(EnvAuthToken, "tok-123")
		t.Setenv(EnvAuthRequired, "notabool")

		cfg := ConfigFromEnv()
		if cfg.Required {
			t.Fatal("expected Required=false for invalid value")
		}
	})
}
