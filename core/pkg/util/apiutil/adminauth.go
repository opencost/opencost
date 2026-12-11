package apiutil

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/env"
)

const bearerPrefix = "Bearer "

// bearerToken returns the credential of a "Bearer <token>" Authorization header. HTTP authentication scheme names
// are case-insensitive (RFC 9110 section 11.1), so "bearer" and "BEARER" are accepted; the token itself is returned
// untouched and compared case-sensitively by the caller.
func bearerToken(authHeader string) (string, bool) {
	if len(authHeader) < len(bearerPrefix) || !strings.EqualFold(authHeader[:len(bearerPrefix)], bearerPrefix) {
		return "", false
	}
	return authHeader[len(bearerPrefix):], true
}

// AdminAuth wraps a handler and requires a Bearer token matching ADMIN_TOKEN.
//
// It fails closed: when ADMIN_TOKEN is not set the endpoint answers 503. When it is set, a
// missing or non-Bearer Authorization header (the scheme name is matched case-insensitively) yields 401 (with WWW-Authenticate: Bearer) and a
// token that does not match yields 403. Every response, including the wrapped handler's, is
// marked Cache-Control: no-store and Pragma: no-cache. The supplied token is never logged or
// echoed back.
func AdminAuth(next httprouter.Handle) httprouter.Handle {
	return func(w http.ResponseWriter, r *http.Request, ps httprouter.Params) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Pragma", "no-cache")

		adminToken := env.Get(env.AdminTokenEnvVar, "")
		if adminToken == "" {
			http.Error(w, "Admin token is required to activate this endpoint; set the ADMIN_TOKEN environment variable", http.StatusServiceUnavailable)
			return
		}

		token, ok := bearerToken(r.Header.Get("Authorization"))
		if !ok {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "Missing or invalid authorization", http.StatusUnauthorized)
			return
		}

		// Comparing fixed-length digests keeps the comparison time independent of both the
		// length and the content of the supplied token.
		got := sha256.Sum256([]byte(token))
		want := sha256.Sum256([]byte(adminToken))
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			http.Error(w, "Missing or invalid authorization", http.StatusForbidden)
			return
		}

		next(w, r, ps)
	}
}
