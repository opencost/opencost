package apiutil

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/env"
)

func TestAdminAuth(t *testing.T) {
	const testToken = "test-admin-token-123"

	tests := []struct {
		name          string
		setToken      string
		authHeader    string
		wantStatus    int
		wantNext      bool
		wantAuthenate string
	}{
		{"no token configured fails closed", "", "", http.StatusServiceUnavailable, false, ""},
		{"no token configured ignores bearer", "", "Bearer anything", http.StatusServiceUnavailable, false, ""},
		{"missing header", testToken, "", http.StatusUnauthorized, false, "Bearer"},
		{"wrong scheme", testToken, "Basic dXNlcjpwYXNz", http.StatusUnauthorized, false, "Bearer"},
		{"wrong token", testToken, "Bearer wrong-token", http.StatusForbidden, false, ""},
		{"prefix of token", testToken, "Bearer " + testToken[:5], http.StatusForbidden, false, ""},
		{"token with suffix", testToken, "Bearer " + testToken + "x", http.StatusForbidden, false, ""},
		{"empty bearer", testToken, "Bearer ", http.StatusForbidden, false, ""},
		{"extra space after prefix", testToken, "Bearer  " + testToken, http.StatusForbidden, false, ""},
		{"correct token", testToken, "Bearer " + testToken, http.StatusOK, true, ""},
		{"lower case scheme", testToken, "bearer " + testToken, http.StatusOK, true, ""},
		{"upper case scheme", testToken, "BEARER " + testToken, http.StatusOK, true, ""},
		{"mixed case scheme", testToken, "bEaReR " + testToken, http.StatusOK, true, ""},
		{"token case still matters", testToken, "bearer " + strings.ToUpper(testToken), http.StatusForbidden, false, ""},
		{"lower case scheme wrong token", testToken, "bearer wrong-token", http.StatusForbidden, false, ""},
		{"lower case scheme without separator", testToken, "bearer" + testToken, http.StatusUnauthorized, false, "Bearer"},
		{"short header", testToken, "Bear", http.StatusUnauthorized, false, "Bearer"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(env.AdminTokenEnvVar, tt.setToken)

			nextCalled := false
			h := AdminAuth(func(w http.ResponseWriter, r *http.Request, ps httprouter.Params) {
				nextCalled = true
				w.WriteHeader(http.StatusOK)
			})

			req := httptest.NewRequest(http.MethodPost, "/x", nil)
			if tt.authHeader != "" {
				req.Header.Set("Authorization", tt.authHeader)
			}
			rec := httptest.NewRecorder()
			h(rec, req, nil)

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if nextCalled != tt.wantNext {
				t.Errorf("nextCalled = %v, want %v", nextCalled, tt.wantNext)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
			if got := rec.Header().Get("Pragma"); got != "no-cache" {
				t.Errorf("Pragma = %q, want no-cache", got)
			}
			if got := rec.Header().Get("WWW-Authenticate"); got != tt.wantAuthenate {
				t.Errorf("WWW-Authenticate = %q, want %q", got, tt.wantAuthenate)
			}
			// the supplied token must never be reflected in the response
			if tt.authHeader != "" && strings.Contains(rec.Body.String(), strings.TrimPrefix(tt.authHeader, "Bearer ")) && len(strings.TrimSpace(strings.TrimPrefix(tt.authHeader, "Bearer "))) > 0 {
				t.Errorf("response body %q echoes the supplied token", rec.Body.String())
			}
		})
	}
}
