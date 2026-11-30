package auth

import (
	"crypto/subtle"
	"log/slog"
	"net/http"
	"os"
	"strings"
)

const (
	EnvAuthToken    = "DUCKTAPE_AUTH_TOKEN"
	EnvAuthRequired = "DUCKTAPE_AUTH_REQUIRED"
	bearerPrefix    = "Bearer "
)

type Config struct {
	Token    string
	Required bool
}

func ConfigFromEnv() Config {
	token := strings.TrimSpace(os.Getenv(EnvAuthToken))
	required := strings.EqualFold(strings.TrimSpace(os.Getenv(EnvAuthRequired)), "true")
	if required {
		if token == "" {
			slog.Warn("DUCKTAPE_AUTH_REQUIRED is enabled without DUCKTAPE_AUTH_TOKEN; all API requests will be rejected")
		}
	}
	return Config{
		Token:    token,
		Required: required,
	}
}

func Middleware(cfg Config, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isAuthorized(cfg, r.Header.Get("Authorization")) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isAuthorized(cfg Config, authHeader string) bool {
	if cfg.Token == "" {
		return !cfg.Required
	}
	if authHeader == "" {
		return !cfg.Required
	}
	if !strings.HasPrefix(authHeader, bearerPrefix) {
		return false
	}
	provided := strings.TrimPrefix(authHeader, bearerPrefix)
	return subtle.ConstantTimeCompare([]byte(provided), []byte(cfg.Token)) == 1
}
