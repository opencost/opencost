package metrics

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/kubecost/events"
)

// UnmatchedRoute is the handler label for requests that no registered route serves. All such
// requests share one label so that arbitrary request paths cannot create new metric series.
const UnmatchedRoute = "unmatched"

// RouteResolver maps a request to the bounded, registered route pattern used as the "handler"
// label of the HTTP metrics (never the raw request path).
type RouteResolver func(r *http.Request) string

// NewRouteResolver returns a RouteResolver for a root mux that delegates "/" to router. A request
// is labelled with the pattern of the mux entry that serves it (such as "/metrics") or, when the
// router serves it, with the router route pattern (such as "/allocation" or "/files/*filepath").
// Requests nothing serves are labelled UnmatchedRoute. router may be nil.
func NewRouteResolver(mux *http.ServeMux, router *httprouter.Router) RouteResolver {
	return func(r *http.Request) string {
		_, pattern := mux.Handler(r)
		if pattern == "" {
			return UnmatchedRoute
		}
		if pattern != "/" || router == nil {
			return pattern
		}
		return routerPattern(router, r.Method, r.URL.Path)
	}
}

// routerPattern returns the pattern of the httprouter route that serves method and path, or
// UnmatchedRoute. httprouter reports only the parameter values of a match, not the route template,
// so the template is rebuilt segment by segment. A value that also appears as a static segment
// ("/users/users/files" for "/users/:id/files") is told apart by probing: swapping a candidate
// segment for a placeholder only keeps the same route matching when that segment is the parameter.
// A catch-all value is the tail of the path, which is exact by construction.
func routerPattern(router *httprouter.Router, method, path string) string {
	handle, params, _ := router.Lookup(method, path)
	if handle == nil {
		return UnmatchedRoute
	}
	if len(params) == 0 {
		return path
	}

	segs := strings.Split(path, "/") // segs[0] is "" for the leading slash
	template := append([]string(nil), segs...)
	probe := append([]string(nil), segs...)
	next := 1
	for n, p := range params {
		if strings.Contains(p.Value, "/") {
			// catch-all: the value is the rest of the path, including its leading slash
			tail := strings.Count(p.Value, "/")
			if tail > len(template)-1 {
				return UnmatchedRoute
			}
			return strings.Join(template[:len(template)-tail], "/") + "/*" + p.Key
		}

		placeholder := fmt.Sprintf("\x00param%d", n)
		found := false
		for i := next; i < len(segs); i++ {
			if segs[i] != p.Value {
				continue
			}
			candidate := append([]string(nil), probe...)
			candidate[i] = placeholder
			h, ps, _ := router.Lookup(method, strings.Join(candidate, "/"))
			if h == nil || !hasParam(ps, p.Key, placeholder) {
				continue
			}
			template[i] = ":" + p.Key
			probe = candidate
			next = i + 1
			found = true
			break
		}
		if !found {
			return UnmatchedRoute
		}
	}
	return strings.Join(template, "/")
}

func hasParam(params httprouter.Params, key, value string) bool {
	for _, p := range params {
		if p.Key == key && p.Value == value {
			return true
		}
	}
	return false
}

// ResponseMetricMiddleware dispatches metric events for handled requests and responses. The
// "handler" label comes from resolve, which must return a bounded set of values; a nil
// resolve labels every request UnmatchedRoute.
func ResponseMetricMiddleware(handler http.Handler, resolve RouteResolver) http.Handler {
	dispatcher := events.GlobalDispatcherFor[HttpHandlerMetricEvent]()

	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		// use a ResponseWriter implementation to record telemetry for the response
		respWriter := &responseWriterAdapter{w: rw}

		// record the method and the matched route of the request (never the raw path, which is
		// attacker-controlled and would create a new metric series per distinct value)
		method := boundedMethod(r.Method)
		route := UnmatchedRoute
		if resolve != nil {
			route = resolve(r)
		}

		// time and execute the handler
		start := time.Now()
		handler.ServeHTTP(respWriter, r)
		duration := time.Since(start)

		// record the response code and size
		code := respWriter.StatusCode()
		size := respWriter.TotalResponseSize()

		dispatcher.Dispatch(HttpHandlerMetricEvent{
			Handler:      route,
			Method:       method,
			Code:         code,
			ResponseTime: duration,
			ResponseSize: size,
		})

	})
}

// boundedMethod returns method if it is a standard HTTP method and "OTHER" otherwise, because
// clients can send any token as a method.
func boundedMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	}
	return "OTHER"
}

// responseWriterAdapter implements http.ResponseWriter and extracts the statusCode.
type responseWriterAdapter struct {
	w          http.ResponseWriter
	written    bool
	statusCode int
	size       uint64
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (wd *responseWriterAdapter) Unwrap() http.ResponseWriter {
	return wd.w
}

func (wd *responseWriterAdapter) Header() http.Header {
	return wd.w.Header()
}

func (wd *responseWriterAdapter) Write(bytes []byte) (int, error) {
	numBytes, err := wd.w.Write(bytes)
	wd.size += uint64(numBytes)
	return numBytes, err
}

func (wd *responseWriterAdapter) WriteHeader(statusCode int) {
	wd.written = true
	wd.statusCode = statusCode
	wd.w.WriteHeader(statusCode)
}

func (wd *responseWriterAdapter) StatusCode() int {
	if !wd.written {
		return http.StatusOK
	}
	return wd.statusCode
}

func (wd *responseWriterAdapter) Status() string {
	return fmt.Sprintf("%d", wd.StatusCode())
}

func (wd *responseWriterAdapter) TotalResponseSize() uint64 {
	return wd.size
}
