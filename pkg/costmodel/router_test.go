package costmodel

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/clustercache"
	"github.com/opencost/opencost/core/pkg/util/apiutil"
	"github.com/opencost/opencost/pkg/cloud/models"
	"github.com/opencost/opencost/pkg/env"
	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAdminAuthMiddleware(t *testing.T) {
	const testToken = "test-admin-token-123"

	nextCalled := false
	next := func(w http.ResponseWriter, r *http.Request, ps httprouter.Params) {
		nextCalled = true
		w.WriteHeader(http.StatusOK)
	}

	tests := []struct {
		name             string
		setToken         string
		authHeader       string
		wantStatus       int
		wantNextCalled   bool
		wantBodySubstr   string
		wantCacheControl string
		wantAuthenticate string
	}{
		{
			name:             "no admin token configured - returns 503",
			setToken:         "",
			authHeader:       "",
			wantStatus:       http.StatusServiceUnavailable,
			wantNextCalled:   false,
			wantBodySubstr:   "Admin token is required to activate this endpoint",
			wantCacheControl: "no-store",
		},
		{
			name:             "no admin token configured - bearer ignored, still 503",
			setToken:         "",
			authHeader:       "Bearer anything",
			wantStatus:       http.StatusServiceUnavailable,
			wantNextCalled:   false,
			wantBodySubstr:   "Admin token is required to activate this endpoint",
			wantCacheControl: "no-store",
		},
		{
			name:             "missing authorization header",
			setToken:         testToken,
			authHeader:       "",
			wantStatus:       http.StatusUnauthorized,
			wantNextCalled:   false,
			wantAuthenticate: "Bearer",
		},
		{
			name:             "wrong authorization scheme",
			setToken:         testToken,
			authHeader:       "Basic dXNlcjpwYXNz",
			wantStatus:       http.StatusUnauthorized,
			wantNextCalled:   false,
			wantAuthenticate: "Bearer",
		},
		{
			name:           "bearer with wrong token",
			setToken:       testToken,
			authHeader:     "Bearer wrong-token",
			wantStatus:     http.StatusForbidden,
			wantNextCalled: false,
		},
		{
			name:           "bearer with correct token",
			setToken:       testToken,
			authHeader:     "Bearer " + testToken,
			wantStatus:     http.StatusOK,
			wantNextCalled: true,
		},
		{
			name:           "bearer token with extra spaces after prefix",
			setToken:       testToken,
			authHeader:     "Bearer  " + testToken,
			wantStatus:     http.StatusForbidden,
			wantNextCalled: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setToken != "" {
				t.Setenv(env.AdminTokenEnvVar, tt.setToken)
			} else {
				t.Setenv(env.AdminTokenEnvVar, "")
			}

			nextCalled = false
			req := httptest.NewRequest(http.MethodPost, "/serviceKey", nil)
			if tt.authHeader != "" {
				req.Header.Set("Authorization", tt.authHeader)
			}
			rec := httptest.NewRecorder()

			handler := adminAuthMiddleware(next)
			handler(rec, req, httprouter.Params{})

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			if nextCalled != tt.wantNextCalled {
				t.Errorf("nextCalled = %v, want %v", nextCalled, tt.wantNextCalled)
			}
			if tt.wantBodySubstr != "" && !strings.Contains(rec.Body.String(), tt.wantBodySubstr) {
				t.Errorf("body = %q, want substring %q", rec.Body.String(), tt.wantBodySubstr)
			}
			if tt.wantCacheControl != "" && rec.Header().Get("Cache-Control") != tt.wantCacheControl {
				t.Errorf("Cache-Control = %q, want %q", rec.Header().Get("Cache-Control"), tt.wantCacheControl)
			}
			// every response, success or failure, must be uncacheable
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store on every response", got)
			}
			if got := rec.Header().Get("Pragma"); got != "no-cache" {
				t.Errorf("Pragma = %q, want no-cache on every response", got)
			}
			if got := rec.Header().Get("WWW-Authenticate"); got != tt.wantAuthenticate {
				t.Errorf("WWW-Authenticate = %q, want %q", got, tt.wantAuthenticate)
			}
		})
	}
}

// routeSources are the files that register HTTP routes on the shared httprouter.Router.
var routeSources = []string{
	"router.go",
	"../cmd/costmodel/costmodel.go",
	"../../core/pkg/util/apiutil/apiutil.go",
}

type registeredRoute struct {
	file, method, path string
	adminProtected     bool
}

// isAdminWrapper reports whether expr is a call to the admin authentication middleware.
func isAdminWrapper(expr ast.Expr) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return false
	}
	switch fn := call.Fun.(type) {
	case *ast.Ident:
		return fn.Name == "adminAuthMiddleware" || fn.Name == "AdminAuth"
	case *ast.SelectorExpr:
		return fn.Sel.Name == "AdminAuth"
	}
	return false
}

// methodName resolves "GET" or http.MethodGet to "GET".
func methodName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.BasicLit:
		return strings.Trim(e.Value, `"`)
	case *ast.SelectorExpr:
		return strings.ToUpper(strings.TrimPrefix(e.Sel.Name, "Method"))
	}
	return ""
}

func stringLit(expr ast.Expr) string {
	if lit, ok := expr.(*ast.BasicLit); ok {
		return strings.Trim(lit.Value, `"`)
	}
	return "<non-literal>"
}

// collectRoutes parses the route registration sources and returns every call made on a
// variable named "router".
func collectRoutes(t *testing.T) []registeredRoute {
	t.Helper()

	var routes []registeredRoute
	for _, file := range routeSources {
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", file, err)
		}

		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			recv, ok := sel.X.(*ast.Ident)
			if !ok || recv.Name != "router" {
				return true
			}

			switch sel.Sel.Name {
			case "GET", "HEAD", "OPTIONS", "POST", "PUT", "PATCH", "DELETE":
				// router.POST(path, handle)
				if len(call.Args) == 2 {
					routes = append(routes, registeredRoute{file, sel.Sel.Name, stringLit(call.Args[0]), isAdminWrapper(call.Args[1])})
				}
			case "Handle", "Handler", "HandlerFunc":
				// router.HandlerFunc(method, path, handler)
				if len(call.Args) == 3 {
					routes = append(routes, registeredRoute{file, methodName(call.Args[0]), stringLit(call.Args[1]), isAdminWrapper(call.Args[2])})
				}
			}
			return true
		})
	}
	return routes
}

// Every route that changes state (anything other than GET, HEAD and OPTIONS) must sit behind
// the admin token. New routes are picked up automatically, so a forgotten wrapper fails here.
func TestStateChangingRoutesRequireAdminAuth(t *testing.T) {
	routes := collectRoutes(t)
	if len(routes) < 30 {
		t.Fatalf("found only %d routes; the route scan is likely broken", len(routes))
	}

	byMethod := map[string]int{}
	for _, r := range routes {
		byMethod[r.method]++

		switch r.method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
			continue
		case "":
			t.Errorf("%s %s: could not determine the method", r.file, r.path)
		}
		if !r.adminProtected {
			t.Errorf("%s: %s %s changes state but is not wrapped in the admin auth middleware", r.file, r.method, r.path)
		}
	}

	// the scan must have seen the state-changing routes it exists to guard
	for _, want := range []string{http.MethodPost, http.MethodDelete} {
		if byMethod[want] == 0 {
			t.Errorf("no %s routes found; the route scan is likely broken (saw %v)", want, byMethod)
		}
	}
}

// Admin routes that only read (export of configuration, Helm values, whole pod objects) must
// still be admin-only.
func TestSensitiveReadRoutesRequireAdminAuth(t *testing.T) {
	wantAdmin := map[string]bool{"/helmValues": true, "/cloud/config/export": true, "/orphanedPods": true}
	seen := map[string]bool{}
	for _, r := range collectRoutes(t) {
		if wantAdmin[r.path] {
			seen[r.path] = true
			if !r.adminProtected {
				t.Errorf("%s %s must be admin-protected", r.method, r.path)
			}
		}
	}
	for p := range wantAdmin {
		if !seen[p] {
			t.Errorf("route %s not found", p)
		}
	}
}

// /orphanedPods returns whole pod objects, so only the admin token may read them.
func TestOrphanedPodsRequiresAdminToken(t *testing.T) {
	router := httprouter.New()
	(&Accesses{ClusterCache: &clustercache.MockClusterCache{Pods: []*clustercache.Pod{
		{Name: "bare-pod", Annotations: map[string]string{"note": "bare-pod-annotation"}},
		{Name: "owned-pod", OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "web"}}},
	}}}).registerRoutes(router)

	for _, tc := range []struct {
		name          string
		adminToken    string
		authorization string
		wantStatus    int
	}{
		{"token unset", "", "Bearer anything", http.StatusServiceUnavailable},
		{"no credential", "tok", "", http.StatusUnauthorized},
		{"not a bearer credential", "tok", "Basic tok", http.StatusUnauthorized},
		{"wrong token", "tok", "Bearer nope", http.StatusForbidden},
		{"correct token", "tok", "Bearer tok", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(env.AdminTokenEnvVar, tc.adminToken)
			req := httptest.NewRequest(http.MethodGet, "/orphanedPods", nil)
			if tc.authorization != "" {
				req.Header.Set("Authorization", tc.authorization)
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			assert.Equal(t, tc.wantStatus, rec.Code)
			body := rec.Body.String()
			if tc.wantStatus == http.StatusOK {
				assert.Contains(t, body, "bare-pod-annotation")
				assert.NotContains(t, body, "owned-pod")
			} else {
				assert.NotContains(t, body, "bare-pod")
			}
		})
	}
}

// Admin operations that used to be reachable with GET have been moved, with no alias left behind.
func TestAdminOperationsAreNotReachableWithGet(t *testing.T) {
	router := httprouter.New()
	(&Accesses{}).registerRoutes(router)
	InitializeCloudCost(router)

	moved := map[string]string{
		"/refreshPricing":       http.MethodPost,
		"/serviceKey":           http.MethodPost,
		"/cloudCost/rebuild":    http.MethodPost,
		"/cloudCost/repair":     http.MethodPost,
		"/cloud/config/enable":  http.MethodPost,
		"/cloud/config/disable": http.MethodPost,
		"/cloud/config/delete":  http.MethodDelete,
	}

	paths := make([]string, 0, len(moved))
	for p := range moved {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	t.Setenv(env.AdminTokenEnvVar, "tok")
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			// GET is not served (405 from httprouter, whose Allow header lists the real method)
			for _, wrong := range []string{http.MethodGet, http.MethodPut} {
				req := httptest.NewRequest(wrong, path, nil)
				req.Header.Set("Authorization", "Bearer tok")
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				if rec.Code != http.StatusMethodNotAllowed {
					t.Errorf("%s %s: status = %d, want 405", wrong, path, rec.Code)
				}
				allow := rec.Header().Get("Allow")
				if !strings.Contains(allow, moved[path]) || strings.Contains(allow, http.MethodGet) {
					t.Errorf("%s %s: Allow = %q, want only %s (plus OPTIONS)", wrong, path, allow, moved[path])
				}
			}

			// the real method demands credentials, even before the handler runs
			req := httptest.NewRequest(moved[path], path, nil)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("%s %s without credentials: status = %d, want 401", moved[path], path, rec.Code)
			}

			req = httptest.NewRequest(moved[path], path, nil)
			req.Header.Set("Authorization", "Bearer nope")
			rec = httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Errorf("%s %s with a wrong token: status = %d, want 403", moved[path], path, rec.Code)
			}
		})
	}
}

func TestAdminOperations_FailClosedWithoutAdminToken(t *testing.T) {
	router := httprouter.New()
	(&Accesses{}).registerRoutes(router)
	InitializeCloudCost(router)

	t.Setenv(env.AdminTokenEnvVar, "")
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/refreshPricing"},
		{http.MethodPost, "/cloudCost/rebuild"},
		{http.MethodDelete, "/cloud/config/delete"},
		{http.MethodGet, "/cloud/config/export"},
		{http.MethodGet, "/helmValues"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", "Bearer anything")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s: status = %d, want 503 while ADMIN_TOKEN is unset", tc.method, tc.path, rec.Code)
		}
	}
}

func TestRouterHandlersSetNoWildcardCORSHeader(t *testing.T) {
	router := httprouter.New()
	(&Accesses{}).registerRoutes(router)

	t.Setenv(env.AdminTokenEnvVar, "")
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/installNamespace"},
		{http.MethodPost, "/refreshPricing"},
	} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
			t.Errorf("%s %s sets Access-Control-Allow-Origin = %q; CORS belongs to the central middleware", tc.method, tc.path, got)
		}
	}
}

func TestWriteData_RedactsSecretsInErrors(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteData(rec, nil, errString(`gcp: {"client_secret": "s3cr3t-Value~1", "private_key": "-----BEGIN PRIVATE KEY-----\nMIIEvQ\n-----END PRIVATE KEY-----\n"}`))

	body := rec.Body.String()
	for _, leaked := range []string{"s3cr3t-Value~1", "MIIEvQ"} {
		if strings.Contains(body, leaked) {
			t.Errorf("response leaks %q: %s", leaked, body)
		}
	}
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
}

type errString string

func (e errString) Error() string { return string(e) }

// failingProvider fails DownloadPricingData with an error that embeds credentials, as a cloud
// SDK error can. Only that method is used by the handler under test.
type failingProvider struct {
	models.Provider
	err error
}

func (p failingProvider) DownloadPricingData() error { return p.err }

func TestRefreshPricingData_RedactsSecretsFromError(t *testing.T) {
	const secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	a := &Accesses{CloudProvider: failingProvider{err: errString("auth failed: aws_secret_access_key=" + secret + " AccountKey=Zm9vYmFyMDEyMw==")}}

	rec := httptest.NewRecorder()
	a.RefreshPricingData(rec, httptest.NewRequest(http.MethodPost, "/refreshPricing", nil), nil)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", rec.Code)
	}
	for _, leaked := range []string{secret, "Zm9vYmFyMDEyMw=="} {
		if strings.Contains(rec.Body.String(), leaked) {
			t.Errorf("response leaks %q: %s", leaked, rec.Body.String())
		}
	}
	if !strings.Contains(rec.Body.String(), "auth failed") {
		t.Errorf("the non-secret part of the error should remain: %s", rec.Body.String())
	}
}

func TestAddServiceKey_RejectsOversizedBody(t *testing.T) {
	t.Setenv("CONFIG_PATH", t.TempDir())
	a := &Accesses{}

	body := "key=" + strings.Repeat("a", apiutil.MaxRequestBodyBytes+1)
	req := httptest.NewRequest(http.MethodPost, "/serviceKey", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	a.AddServiceKey(rec, req, nil)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", rec.Code)
	}
}

func TestAddServiceKey_WritesPrivateFile(t *testing.T) {
	t.Setenv("CONFIG_PATH", t.TempDir())
	a := &Accesses{}

	req := httptest.NewRequest(http.MethodPost, "/serviceKey", strings.NewReader("key=secret-key-material"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	a.AddServiceKey(rec, req, nil)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	path := env.GetGCPAuthSecretFilePath()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("service key file not written: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("service key file mode = %o, want 600", got)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "secret-key-material" {
		t.Errorf("service key content = %q, err %v", data, err)
	}
}

func TestAddServiceKey_TightensExistingFileMode(t *testing.T) {
	t.Setenv("CONFIG_PATH", t.TempDir())
	path := env.GetGCPAuthSecretFilePath()
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/serviceKey", strings.NewReader("key=new"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	(&Accesses{}).AddServiceKey(rec, req, nil)

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("mode after rewrite = %o, want 600", got)
	}
}

func TestAddServiceKey_WriteFailureReturns500WithoutPath(t *testing.T) {
	// CONFIG_PATH points at a directory that does not exist, so the write must fail.
	missing := filepath.Join(t.TempDir(), "does", "not", "exist")
	t.Setenv("CONFIG_PATH", missing)

	req := httptest.NewRequest(http.MethodPost, "/serviceKey", strings.NewReader("key=abc"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	(&Accesses{}).AddServiceKey(rec, req, nil)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if strings.Contains(rec.Body.String(), missing) {
		t.Errorf("response leaks the filesystem path: %s", rec.Body.String())
	}
}
