package auth

import (
	"errors"
	"net/http"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/core/pkg/protocol"
)

var proto = protocol.HTTP()

// MeResponse is returned by GET /me.
type MeResponse struct {
	// AuthMode is "none" when OpenCost does not identify users. Clients
	// should then behave as they do without auth.
	AuthMode Mode     `json:"authMode"`
	User     string   `json:"user,omitempty"`
	Groups   []string `json:"groups"`
	// IsAdmin is true when the user is in one of AUTH_ADMIN_GROUPS.
	IsAdmin bool `json:"isAdmin"`
}

// MeHandler returns the caller's identity.
func (a *Authenticator) MeHandler() httprouter.Handle {
	return func(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
		w.Header().Set("Cache-Control", "no-store")

		id, err := a.Identify(r)
		if err != nil {
			if errors.Is(err, ErrUntrustedSource) {
				log.DedupedWarningf(5, "auth: rejected identity request from untrusted source %s", r.RemoteAddr)
			}
			proto.WriteError(w, protocol.HTTPError{StatusCode: http.StatusUnauthorized, Body: err.Error()})
			return
		}

		resp := MeResponse{AuthMode: a.mode, Groups: []string{}}
		if id != nil {
			resp.User = id.User
			if id.Groups != nil {
				resp.Groups = id.Groups
			}
			resp.IsAdmin = a.IsAdmin(id)
		}
		proto.WriteData(w, resp)
	}
}
