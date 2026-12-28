package apiutil

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/log"
)

func TestApplyContainerDiagnosticEndpoints_AdminProtection(t *testing.T) {
	const token = "diag-admin-token"
	router := httprouter.New()
	ApplyContainerDiagnosticEndpoints(router)

	original := log.GetLogLevel()
	t.Cleanup(func() { _ = log.SetLogLevel(original) })

	for _, path := range []string{"/logs/level", "/logs/exclude"} {
		t.Run(path, func(t *testing.T) {
			body := `{"level":"debug","patterns":["x"]}`

			t.Setenv(env.AdminTokenEnvVar, "")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
			if rec.Code != http.StatusServiceUnavailable {
				t.Errorf("POST without ADMIN_TOKEN configured: status = %d, want 503", rec.Code)
			}

			t.Setenv(env.AdminTokenEnvVar, token)
			rec = httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("POST without credentials: status = %d, want 401", rec.Code)
			}

			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+token)
			rec = httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("POST with credentials: status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
			}

			// reads stay open and do not emit a wildcard CORS header
			rec = httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusOK {
				t.Errorf("GET: status = %d, want 200", rec.Code)
			}
			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
				t.Errorf("GET sets Access-Control-Allow-Origin = %q; CORS is the central middleware's job", got)
			}
		})
	}
}

func TestLogSetters_RejectOversizedBody(t *testing.T) {
	t.Setenv(env.AdminTokenEnvVar, "t")
	router := httprouter.New()
	ApplyContainerDiagnosticEndpoints(router)

	for _, path := range []string{"/logs/level", "/logs/exclude"} {
		huge := `{"level":"` + strings.Repeat("a", MaxRequestBodyBytes+10) + `"}`
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(huge))
		req.Header.Set("Authorization", "Bearer t")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: oversized body status = %d, want 400", path, rec.Code)
		}
	}
}

func TestApplyContainerDiagnosticEndpoints_PProfOptIn(t *testing.T) {
	pprofPaths := []string{
		"/debug/pprof/",
		"/debug/pprof/cmdline",
		"/debug/pprof/profile",
		"/debug/pprof/symbol",
		"/debug/pprof/trace",
		"/debug/pprof/goroutine",
		"/debug/pprof/heap",
	}

	for _, envVal := range []string{"", "false"} {
		t.Run("disabled_"+envVal, func(t *testing.T) {
			t.Setenv(env.PProfEnabledEnvVar, envVal)
			router := httprouter.New()
			ApplyContainerDiagnosticEndpoints(router)

			for _, path := range pprofPaths {
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
				if rec.Code != http.StatusNotFound {
					t.Errorf("GET %s with %s=%q: status = %d, want 404", path, env.PProfEnabledEnvVar, envVal, rec.Code)
				}
			}
		})
	}

	t.Run("enabled", func(t *testing.T) {
		t.Setenv(env.PProfEnabledEnvVar, "true")
		router := httprouter.New()
		ApplyContainerDiagnosticEndpoints(router)

		for _, path := range pprofPaths {
			if handle, _, _ := router.Lookup(http.MethodGet, path); handle == nil {
				t.Errorf("GET %s not registered when %s=true", path, env.PProfEnabledEnvVar)
			}
		}

		for _, path := range []string{"/debug/pprof/", "/debug/pprof/cmdline", "/debug/pprof/goroutine", "/debug/pprof/heap"} {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusOK {
				t.Errorf("GET %s with %s=true: status = %d, want 200", path, env.PProfEnabledEnvVar, rec.Code)
			}
		}
	})
}
