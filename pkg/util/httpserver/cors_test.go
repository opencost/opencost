package httpserver

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
}

func do(h http.Handler, method, origin string, hdr map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/allocation", nil)
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func assertNoCORSHeaders(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	for k := range rec.Header() {
		if strings.HasPrefix(strings.ToLower(k), "access-control-") {
			t.Errorf("unexpected CORS header %s: %s", k, rec.Header().Get(k))
		}
	}
}

func TestCORSMiddleware_EmptyAllowlistEmitsNothing(t *testing.T) {
	for _, list := range [][]string{nil, {}, {""}, {"  "}} {
		h := CORSMiddleware(list)(okHandler())

		rec := do(h, http.MethodGet, "https://evil.example", nil)
		if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
			t.Fatalf("list %q: request must reach the handler, got %d %q", list, rec.Code, rec.Body.String())
		}
		assertNoCORSHeaders(t, rec)

		pre := do(h, http.MethodOptions, "https://evil.example", map[string]string{"Access-Control-Request-Method": "GET"})
		assertNoCORSHeaders(t, pre)
	}
}

func TestCORSMiddleware_WildcardEntriesAreIgnored(t *testing.T) {
	for _, list := range [][]string{{"*"}, {"https://*.example.com"}} {
		h := CORSMiddleware(list)(okHandler())
		rec := do(h, http.MethodGet, "https://a.example.com", nil)
		assertNoCORSHeaders(t, rec)
	}
}

func TestCORSMiddleware_AllowedOrigin(t *testing.T) {
	h := CORSMiddleware([]string{"https://ui.example.com", " https://other.example.com "})(okHandler())

	for _, origin := range []string{"https://ui.example.com", "https://other.example.com"} {
		rec := do(h, http.MethodGet, origin, nil)
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != origin {
			t.Errorf("origin %s: Access-Control-Allow-Origin = %q, want the origin echoed", origin, got)
		}
		if got := rec.Header().Values("Vary"); !containsFold(got, "Origin") {
			t.Errorf("origin %s: Vary = %v, want it to include Origin", origin, got)
		}
		if got := rec.Header().Get("Access-Control-Allow-Credentials"); got != "" {
			t.Errorf("credentials must not be allowed, got %q", got)
		}
		if rec.Body.String() != "ok" {
			t.Errorf("handler did not run")
		}
	}
}

func TestCORSMiddleware_DisallowedOrigin(t *testing.T) {
	h := CORSMiddleware([]string{"https://ui.example.com"})(okHandler())

	for _, origin := range []string{
		"https://evil.example",
		"https://ui.example.com.evil.example",
		"http://ui.example.com",
		"https://ui.example.com:8443",
		"null",
	} {
		rec := do(h, http.MethodGet, origin, nil)
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Errorf("origin %s: Access-Control-Allow-Origin = %q, want none", origin, got)
		}
		if !containsFold(rec.Header().Values("Vary"), "Origin") {
			t.Errorf("origin %s: responses must vary on Origin", origin)
		}
	}
}

func TestCORSMiddleware_Preflight(t *testing.T) {
	h := CORSMiddleware([]string{"https://ui.example.com"})(okHandler())

	rec := do(h, http.MethodOptions, "https://ui.example.com", map[string]string{
		"Access-Control-Request-Method":  "POST",
		"Access-Control-Request-Headers": "authorization",
	})
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "https://ui.example.com" {
		t.Errorf("preflight Access-Control-Allow-Origin = %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Methods"); got != "POST" {
		t.Errorf("preflight allow-methods = %q, want only the requested allowed method", got)
	}
	if got := strings.ToLower(rec.Header().Get("Access-Control-Allow-Headers")); got != "authorization" {
		t.Errorf("preflight allow-headers = %q", got)
	}

	// PUT is not used by the API, so it is not allowed cross-origin
	rec = do(h, http.MethodOptions, "https://ui.example.com", map[string]string{"Access-Control-Request-Method": "PUT"})
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Errorf("PUT preflight Access-Control-Allow-Origin = %q, want none", got)
	}

	// arbitrary request headers are not allowed
	rec = do(h, http.MethodOptions, "https://ui.example.com", map[string]string{
		"Access-Control-Request-Method":  "GET",
		"Access-Control-Request-Headers": "x-evil",
	})
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Errorf("preflight with a disallowed header got Access-Control-Allow-Origin = %q, want none", got)
	}
}

func containsFold(values []string, want string) bool {
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), want) {
				return true
			}
		}
	}
	return false
}
