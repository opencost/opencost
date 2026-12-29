package metrics

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/kubecost/events"
)

func noop(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
	_, _ = w.Write([]byte("ok"))
}

func newTestHandlers() (*http.ServeMux, *httprouter.Router) {
	router := httprouter.New()
	router.GET("/allocation", noop)
	router.POST("/refreshPricing", noop)
	router.GET("/users/:id/files", noop)
	router.GET("/static/*filepath", noop)

	mux := http.NewServeMux()
	mux.Handle("/", router)
	mux.Handle("/metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	return mux, router
}

func TestRouteResolver(t *testing.T) {
	mux, router := newTestHandlers()
	resolve := NewRouteResolver(mux, router)

	tests := []struct {
		method, path, want string
	}{
		{"GET", "/allocation", "/allocation"},
		{"POST", "/refreshPricing", "/refreshPricing"},
		{"GET", "/metrics", "/metrics"},
		{"GET", "/users/42/files", "/users/:id/files"},
		{"GET", "/users/abc-123/files", "/users/:id/files"},
		{"GET", "/static/css/app.css", "/static/*filepath"},
		{"GET", "/static/a", "/static/*filepath"},
		// parameter values that repeat static text of the route must not change the label
		{"GET", "/users/u/files", "/users/:id/files"},
		{"GET", "/users/users/files", "/users/:id/files"},
		{"GET", "/users/files/files", "/users/:id/files"},
		{"GET", "/static/static", "/static/*filepath"},
		{"GET", "/static/static/static/x", "/static/*filepath"},
		{"GET", "/does/not/exist", UnmatchedRoute},
		{"GET", "/allocation/../../etc/passwd", UnmatchedRoute},
		{"GET", "/random-" + "8f3a9c1d", UnmatchedRoute},
		{"POST", "/allocation", UnmatchedRoute}, // route exists, but not for this method
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, "http://example.com"+tt.path, nil)
			if got := resolve(req); got != tt.want {
				t.Errorf("resolve() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRouteResolver_NilRouter(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {})
	resolve := NewRouteResolver(mux, nil)

	if got := resolve(httptest.NewRequest("GET", "/healthz", nil)); got != "/healthz" {
		t.Errorf("healthz = %q", got)
	}
	if got := resolve(httptest.NewRequest("GET", "/anything", nil)); got != "/" {
		t.Errorf("catch-all without router = %q, want the mux pattern", got)
	}
}

func TestRouterPattern_ValueNotFoundInPath(t *testing.T) {
	// Params that cannot be located in the path must degrade to the unmatched label, not panic.
	router := httprouter.New()
	router.GET("/a/:x", noop)
	if got := routerPattern(router, "GET", "/a/val"); got != "/a/:x" {
		t.Errorf("routerPattern = %q", got)
	}
	if got := routerPattern(router, "GET", "/b/val"); got != UnmatchedRoute {
		t.Errorf("routerPattern = %q", got)
	}
}

func TestBoundedMethod(t *testing.T) {
	if got := boundedMethod("GET"); got != "GET" {
		t.Errorf("GET = %q", got)
	}
	if got := boundedMethod("BREW"); got != "OTHER" {
		t.Errorf("BREW = %q, want OTHER", got)
	}
}

func TestResponseMetricMiddleware_LabelsByRoute(t *testing.T) {
	mux, router := newTestHandlers()

	var (
		mu     sync.Mutex
		seen   []HttpHandlerMetricEvent
		notify = make(chan struct{}, 64)
	)
	dispatcher := events.GlobalDispatcherFor[HttpHandlerMetricEvent]()
	dispatcher.AddEventHandler(func(e HttpHandlerMetricEvent) {
		mu.Lock()
		seen = append(seen, e)
		mu.Unlock()
		notify <- struct{}{}
	})

	h := ResponseMetricMiddleware(mux, NewRouteResolver(mux, router))
	paths := []string{"/users/1/files", "/users/2/files", "/nope-1", "/nope-2", "/allocation"}
	for _, p := range paths {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("BREW", p, nil))
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", p, nil))
	}
	for i := 0; i < 2*len(paths); i++ {
		select {
		case <-notify:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for metric event %d", i)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	handlers := map[string]bool{}
	for _, e := range seen {
		handlers[e.Handler] = true
		if e.Method != "GET" && e.Method != "OTHER" {
			t.Errorf("unbounded method label %q", e.Method)
		}
	}
	want := map[string]bool{"/users/:id/files": true, UnmatchedRoute: true, "/allocation": true}
	if len(handlers) != len(want) {
		t.Errorf("handler labels = %v, want exactly %v", handlers, want)
	}
	for k := range want {
		if !handlers[k] {
			t.Errorf("missing handler label %q in %v", k, handlers)
		}
	}
}

func TestResponseMetricMiddleware_NilResolver(t *testing.T) {
	notify := make(chan HttpHandlerMetricEvent, 4)
	events.GlobalDispatcherFor[HttpHandlerMetricEvent]().AddEventHandler(func(e HttpHandlerMetricEvent) {
		notify <- e
	})

	h := ResponseMetricMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}), nil)
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/secret/path/xyz", nil))

	select {
	case e := <-notify:
		if e.Handler != UnmatchedRoute {
			t.Fatalf("handler label = %q, want %q", e.Handler, UnmatchedRoute)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for metric event")
	}
}

// The label is the route template whatever the parameter values are, including values that equal a static
// segment or each other.
func TestRouterPattern_ParameterValuesRepeatingStaticText(t *testing.T) {
	router := httprouter.New()
	router.GET("/pods/:ns/:name/logs", noop)
	router.GET("/a/:x/b/:y", noop)
	router.GET("/files/:id/*rest", noop)

	tests := []struct{ path, want string }{
		{"/pods/logs/logs/logs", "/pods/:ns/:name/logs"},
		{"/pods/pods/pods/logs", "/pods/:ns/:name/logs"},
		{"/pods/x/x/logs", "/pods/:ns/:name/logs"},
		{"/a/b/b/a", "/a/:x/b/:y"},
		{"/a/a/b/a", "/a/:x/b/:y"},
		{"/a/b/b/b", "/a/:x/b/:y"},
		{"/files/files/files", "/files/:id/*rest"},
		{"/files/id/files/files", "/files/:id/*rest"},
		{"/files/x/a/b/c", "/files/:id/*rest"},
	}
	for _, tt := range tests {
		if got := routerPattern(router, "GET", tt.path); got != tt.want {
			t.Errorf("routerPattern(%q) = %q, want %q", tt.path, got, tt.want)
		}
	}
}

func TestResponseWriterAdapter_Unwrap(t *testing.T) {
	recorder := httptest.NewRecorder()
	var adapter http.ResponseWriter = &responseWriterAdapter{w: recorder}

	unwrapper, ok := adapter.(interface{ Unwrap() http.ResponseWriter })
	if !ok {
		t.Fatal("the adapter has no Unwrap method")
	}
	if unwrapper.Unwrap() != http.ResponseWriter(recorder) {
		t.Error("Unwrap did not return the wrapped writer")
	}

	if err := http.NewResponseController(adapter).Flush(); err != nil || !recorder.Flushed {
		t.Errorf("flush through the adapter: err = %v, flushed = %v", err, recorder.Flushed)
	}

	// The adapter must not add anything the wrapped writer cannot do.
	err := http.NewResponseController(adapter).SetWriteDeadline(time.Now())
	if !errors.Is(err, http.ErrNotSupported) {
		t.Errorf("SetWriteDeadline on a recorder: err = %v, want http.ErrNotSupported", err)
	}
}
