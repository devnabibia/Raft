package server_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/devnabibia/Raft/internal/server"
)

func TestRequireBearerToken(t *testing.T) {
	const token = "0123456789abcdef0123456789abcdef"
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	handler := server.RequireBearerToken(token, next)

	for _, tc := range []struct {
		name string
		path string
		auth string
		want int
	}{
		{name: "missing", path: "/kv/key", want: http.StatusUnauthorized},
		{name: "wrong", path: "/kv/key", auth: "Bearer wrong", want: http.StatusUnauthorized},
		{name: "valid", path: "/kv/key", auth: "Bearer " + token, want: http.StatusNoContent},
		{name: "health is public", path: "/healthz", want: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
		})
	}
}

func TestValidateClientToken(t *testing.T) {
	if err := server.ValidateClientToken(""); err == nil {
		t.Fatal("empty token must be rejected")
	}
	if err := server.ValidateClientToken("too-short"); err == nil {
		t.Fatal("short token must be rejected")
	}
	if err := server.ValidateClientToken("0123456789abcdef0123456789abcdef"); err != nil {
		t.Fatalf("32-byte token should be accepted: %v", err)
	}
}
