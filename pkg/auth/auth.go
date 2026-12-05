// Package auth identifies the user behind an API request.
//
// OpenCost does not log users in. In proxy mode, a reverse proxy in front of
// OpenCost (oauth2-proxy, Pomerium, an OIDC ingress) authenticates the user
// and passes the user and groups in request headers. Those headers are only
// accepted from a trusted source: a configured CIDR, a shared secret added by
// the proxy, or both.
package auth

import (
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/opencost/opencost/pkg/env"
)

// Mode is how OpenCost identifies users.
type Mode string

const (
	// ModeNone does not identify users. This is the default and keeps the
	// existing behaviour.
	ModeNone Mode = "none"
	// ModeProxy reads the user and groups from headers set by a trusted
	// reverse proxy.
	ModeProxy Mode = "proxy"
)

var (
	// ErrUntrustedSource is returned when a request did not come through the
	// trusted proxy.
	ErrUntrustedSource = errors.New("request did not come from a trusted proxy")
	// ErrUnauthenticated is returned when a trusted request carries no user.
	ErrUnauthenticated = errors.New("no authenticated user")
)

// Config configures an Authenticator.
type Config struct {
	Mode Mode

	// UserHeader and GroupsHeader name the headers the proxy sets. Groups are
	// a comma-separated list, and the header may be repeated.
	UserHeader   string
	GroupsHeader string

	// TrustedCIDRs are the source addresses identity headers are accepted
	// from. A bare IP is treated as a single-address range.
	TrustedCIDRs []string

	// Secret, if set, must be sent by the proxy in SecretHeader.
	SecretHeader string
	Secret       string

	// AdminGroups are the groups whose members are OpenCost admins.
	AdminGroups []string
}

// ConfigFromEnv builds a Config from environment variables.
func ConfigFromEnv() Config {
	return Config{
		Mode:         Mode(strings.ToLower(strings.TrimSpace(env.GetAuthMode()))),
		UserHeader:   env.GetAuthProxyUserHeader(),
		GroupsHeader: env.GetAuthProxyGroupsHeader(),
		TrustedCIDRs: env.GetAuthProxyTrustedCIDRs(),
		SecretHeader: env.GetAuthProxySecretHeader(),
		Secret:       env.GetAuthProxySecret(),
		AdminGroups:  env.GetAuthAdminGroups(),
	}
}

// Identity is the user behind a request.
type Identity struct {
	User   string
	Groups []string
}

// Authenticator identifies users according to its Config.
type Authenticator struct {
	mode         Mode
	userHeader   string
	groupsHeader string
	trusted      []*net.IPNet
	secretHeader string
	secret       []byte
	adminGroups  map[string]struct{}
}

// New validates cfg and returns an Authenticator. In proxy mode at least one
// of TrustedCIDRs or Secret must be set, so that identity headers are never
// accepted from arbitrary clients.
func New(cfg Config) (*Authenticator, error) {
	a := &Authenticator{
		mode:        cfg.Mode,
		adminGroups: map[string]struct{}{},
	}
	if a.mode == "" {
		a.mode = ModeNone
	}

	switch a.mode {
	case ModeNone:
		return a, nil
	case ModeProxy:
	default:
		return nil, fmt.Errorf("unknown auth mode %q: must be %q or %q", cfg.Mode, ModeNone, ModeProxy)
	}

	a.userHeader = strings.TrimSpace(cfg.UserHeader)
	a.groupsHeader = strings.TrimSpace(cfg.GroupsHeader)
	if a.userHeader == "" {
		return nil, errors.New("proxy auth requires a user header")
	}

	trusted, err := parseTrustedCIDRs(cfg.TrustedCIDRs)
	if err != nil {
		return nil, err
	}
	a.trusted = trusted

	if cfg.Secret != "" {
		if err := a.setSecret(cfg.SecretHeader, cfg.Secret); err != nil {
			return nil, err
		}
	}

	if len(a.trusted) == 0 && a.secret == nil {
		return nil, errors.New("proxy auth requires trusted CIDRs, a shared secret, or both")
	}

	for _, g := range cfg.AdminGroups {
		if g = strings.TrimSpace(g); g != "" {
			a.adminGroups[g] = struct{}{}
		}
	}

	return a, nil
}

func parseTrustedCIDRs(cidrs []string) ([]*net.IPNet, error) {
	var trusted []*net.IPNet
	for _, c := range cidrs {
		c = strings.TrimSpace(c)
		if c == "" {
			continue
		}
		ipNet, err := parseCIDR(c)
		if err != nil {
			return nil, fmt.Errorf("invalid trusted CIDR %q: %w", c, err)
		}
		trusted = append(trusted, ipNet)
	}
	return trusted, nil
}

// setSecret validates and stores the shared secret. It must be called after
// the user and groups headers are set.
func (a *Authenticator) setSecret(header, secret string) error {
	header = strings.TrimSpace(header)
	if header == "" {
		return errors.New("proxy auth secret requires a secret header")
	}
	// The user and groups are echoed back by /me, so the secret must not
	// share a header with them.
	if strings.EqualFold(header, a.userHeader) || strings.EqualFold(header, a.groupsHeader) {
		return errors.New("proxy auth secret header must differ from the user and groups headers")
	}
	a.secretHeader = header
	a.secret = []byte(secret)
	return nil
}

// Mode returns the configured mode.
func (a *Authenticator) Mode() Mode {
	return a.mode
}

// Identify returns the user behind r. In ModeNone it returns nil, nil.
func (a *Authenticator) Identify(r *http.Request) (*Identity, error) {
	if a.mode != ModeProxy {
		return nil, nil
	}

	if !a.isTrusted(r) {
		return nil, ErrUntrustedSource
	}

	users := r.Header.Values(a.userHeader)
	if len(users) != 1 {
		return nil, ErrUnauthenticated
	}
	user := strings.TrimSpace(users[0])
	if user == "" {
		return nil, ErrUnauthenticated
	}

	var groups []string
	if a.groupsHeader != "" {
		groups = parseGroups(r.Header.Values(a.groupsHeader))
	}

	return &Identity{User: user, Groups: groups}, nil
}

// IsAdmin reports whether id belongs to one of the admin groups.
func (a *Authenticator) IsAdmin(id *Identity) bool {
	if id == nil {
		return false
	}
	for _, g := range id.Groups {
		if _, ok := a.adminGroups[g]; ok {
			return true
		}
	}
	return false
}

// isTrusted checks every configured trust condition: the source address must
// be in a trusted CIDR (if any are set) and the shared secret must match (if
// one is set).
func (a *Authenticator) isTrusted(r *http.Request) bool {
	if a.secret != nil {
		got := r.Header.Get(a.secretHeader)
		if subtle.ConstantTimeCompare([]byte(got), a.secret) != 1 {
			return false
		}
	}

	if len(a.trusted) > 0 {
		ip := remoteIP(r)
		if ip == nil {
			return false
		}
		for _, n := range a.trusted {
			if n.Contains(ip) {
				return true
			}
		}
		return false
	}

	return true
}

// remoteIP returns the address of the direct peer. Forwarding headers such as
// X-Forwarded-For are ignored, because the client controls them.
func remoteIP(r *http.Request) net.IP {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	// Link-local IPv6 peers carry a zone, e.g. fe80::1%eth0, which ParseIP
	// rejects. CIDR matching only uses the address, so drop the zone.
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i]
	}
	return net.ParseIP(host)
}

func parseCIDR(s string) (*net.IPNet, error) {
	if !strings.Contains(s, "/") {
		ip := net.ParseIP(s)
		if ip == nil {
			return nil, errors.New("not an IP address or CIDR")
		}
		bits := 128
		if ip.To4() != nil {
			ip = ip.To4()
			bits = 32
		}
		return &net.IPNet{IP: ip, Mask: net.CIDRMask(bits, bits)}, nil
	}
	_, ipNet, err := net.ParseCIDR(s)
	return ipNet, err
}

// parseGroups splits comma-separated header values, trims them, and drops
// empty and duplicate entries while keeping order.
func parseGroups(values []string) []string {
	var groups []string
	seen := map[string]struct{}{}
	for _, v := range values {
		for _, g := range strings.Split(v, ",") {
			g = strings.TrimSpace(g)
			if g == "" {
				continue
			}
			if _, ok := seen[g]; ok {
				continue
			}
			seen[g] = struct{}{}
			groups = append(groups, g)
		}
	}
	return groups
}
