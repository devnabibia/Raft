package server

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// RequireBearerToken protects every client API route except the liveness probe.
// The daemon validates token strength before constructing this middleware.
func RequireBearerToken(token string, next http.Handler) http.Handler {
	expected := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		provided := []byte(r.Header.Get("Authorization"))
		if len(provided) != len(expected) || subtle.ConstantTimeCompare(provided, expected) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ValidateClientToken requires a high-entropy bearer token of at least 32 bytes.
func ValidateClientToken(token string) error {
	if len([]byte(strings.TrimSpace(token))) < 32 {
		return http.ErrNoCookie // stable non-secret configuration error
	}
	return nil
}
