// Package httpserver holds the HTTP server plumbing shared by the cost-model and agent
// commands: the CORS allowlist middleware, an http.Server with sane timeouts, and optional TLS
// serving with certificate reload.
package httpserver

import (
	"net/http"
	"strings"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/rs/cors"
)

// CORSMiddleware returns middleware that answers cross-origin requests only for the exact
// origins in allowedOrigins (for example "https://opencost.example.com").
//
//   - An empty list emits no CORS headers at all, so browsers keep their same-origin policy.
//   - Matching is exact. Entries containing a wildcard are ignored (fail closed) and logged.
//   - Responses carry Vary: Origin so caches do not serve one origin's headers to another.
//   - Only the methods and request headers the API actually uses are allowed, and
//     credentials (cookies) are not.
func CORSMiddleware(allowedOrigins []string) func(http.Handler) http.Handler {
	origins := make([]string, 0, len(allowedOrigins))
	for _, o := range allowedOrigins {
		o = strings.TrimSpace(o)
		switch {
		case o == "":
		case strings.Contains(o, "*"):
			log.Warnf("Ignoring CORS allowed origin %q: wildcards are not supported, list exact origins", o)
		default:
			origins = append(origins, o)
		}
	}

	if len(origins) == 0 {
		return func(next http.Handler) http.Handler { return next }
	}

	c := cors.New(cors.Options{
		AllowedOrigins:   origins,
		AllowedMethods:   []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodDelete},
		AllowedHeaders:   []string{"Authorization", "Content-Type"},
		AllowCredentials: false,
	})
	return c.Handler
}
