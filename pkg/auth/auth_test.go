package auth

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/opencost/opencost/pkg/env"
)

func proxyConfig() Config {
	return Config{
		Mode:         ModeProxy,
		UserHeader:   "X-Forwarded-User",
		GroupsHeader: "X-Forwarded-Groups",
		TrustedCIDRs: []string{"10.0.0.0/8"},
		SecretHeader: "X-OpenCost-Proxy-Secret",
		AdminGroups:  []string{"opencost-admins"},
	}
}

func TestNew(t *testing.T) {
	tests := map[string]struct {
		cfg     Config
		wantErr bool
	}{
		"empty mode is none":      {cfg: Config{}},
		"none":                    {cfg: Config{Mode: ModeNone}},
		"unknown mode":            {cfg: Config{Mode: "oidc"}, wantErr: true},
		"proxy with CIDRs":        {cfg: proxyConfig()},
		"proxy with bare IP":      {cfg: Config{Mode: ModeProxy, UserHeader: "X-User", TrustedCIDRs: []string{"127.0.0.1", "::1"}}},
		"proxy with secret only":  {cfg: Config{Mode: ModeProxy, UserHeader: "X-User", SecretHeader: "X-Secret", Secret: "s3cret"}},
		"proxy without trust":     {cfg: Config{Mode: ModeProxy, UserHeader: "X-User"}, wantErr: true},
		"proxy with blank CIDRs":  {cfg: Config{Mode: ModeProxy, UserHeader: "X-User", TrustedCIDRs: []string{" ", ""}}, wantErr: true},
		"proxy with invalid CIDR": {cfg: Config{Mode: ModeProxy, UserHeader: "X-User", TrustedCIDRs: []string{"10.0.0.0/99"}}, wantErr: true},
		"proxy with invalid IP":   {cfg: Config{Mode: ModeProxy, UserHeader: "X-User", TrustedCIDRs: []string{"not-an-ip"}}, wantErr: true},
		"proxy without user hdr":  {cfg: Config{Mode: ModeProxy, TrustedCIDRs: []string{"10.0.0.0/8"}}, wantErr: true},
		"secret without header":   {cfg: Config{Mode: ModeProxy, UserHeader: "X-User", Secret: "s3cret"}, wantErr: true},
		"secret header is user":   {cfg: Config{Mode: ModeProxy, UserHeader: "X-User", SecretHeader: "x-user", Secret: "s3cret"}, wantErr: true},
		"secret header is groups": {cfg: Config{Mode: ModeProxy, UserHeader: "X-User", GroupsHeader: "X-Groups", SecretHeader: "X-GROUPS", Secret: "s3cret"}, wantErr: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := New(tt.cfg)
			if (err != nil) != tt.wantErr {
				t.Fatalf("New() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestConfigFromEnv(t *testing.T) {
	t.Setenv(env.AuthModeEnvVar, " Proxy ")
	t.Setenv(env.AuthProxyTrustedCIDRsEnvVar, "10.0.0.0/8,127.0.0.1")
	t.Setenv(env.AuthAdminGroupsEnvVar, "admins")

	cfg := ConfigFromEnv()
	if cfg.Mode != ModeProxy {
		t.Errorf("Mode = %q, want %q", cfg.Mode, ModeProxy)
	}
	if cfg.UserHeader != "X-Forwarded-User" || cfg.GroupsHeader != "X-Forwarded-Groups" {
		t.Errorf("default headers = %q, %q", cfg.UserHeader, cfg.GroupsHeader)
	}
	if !reflect.DeepEqual(cfg.TrustedCIDRs, []string{"10.0.0.0/8", "127.0.0.1"}) {
		t.Errorf("TrustedCIDRs = %v", cfg.TrustedCIDRs)
	}
	if _, err := New(cfg); err != nil {
		t.Errorf("New() error = %v", err)
	}
}

func TestIdentify(t *testing.T) {
	withSecret := proxyConfig()
	withSecret.TrustedCIDRs = nil
	withSecret.Secret = "s3cret"

	both := proxyConfig()
	both.Secret = "s3cret"

	tests := map[string]struct {
		cfg        Config
		remoteAddr string
		headers    map[string][]string
		want       *Identity
		wantErr    error
	}{
		"trusted source": {
			cfg:        proxyConfig(),
			remoteAddr: "10.1.2.3:4567",
			headers: map[string][]string{
				"X-Forwarded-User":   {"alice@example.com"},
				"X-Forwarded-Groups": {"team-a, team-b,,team-a", "team-c"},
			},
			want: &Identity{User: "alice@example.com", Groups: []string{"team-a", "team-b", "team-c"}},
		},
		"no groups": {
			cfg:        proxyConfig(),
			remoteAddr: "10.1.2.3:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"bob"}},
			want:       &Identity{User: "bob"},
		},
		"untrusted source": {
			cfg:        proxyConfig(),
			remoteAddr: "192.168.1.1:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"alice"}},
			wantErr:    ErrUntrustedSource,
		},
		"forwarded-for is ignored": {
			cfg:        proxyConfig(),
			remoteAddr: "192.168.1.1:4567",
			headers: map[string][]string{
				"X-Forwarded-User": {"alice"},
				"X-Forwarded-For":  {"10.1.2.3"},
				"X-Real-Ip":        {"10.1.2.3"},
			},
			wantErr: ErrUntrustedSource,
		},
		"unparseable remote address": {
			cfg:        proxyConfig(),
			remoteAddr: "garbage",
			headers:    map[string][]string{"X-Forwarded-User": {"alice"}},
			wantErr:    ErrUntrustedSource,
		},
		"missing user": {
			cfg:        proxyConfig(),
			remoteAddr: "10.1.2.3:4567",
			wantErr:    ErrUnauthenticated,
		},
		"blank user": {
			cfg:        proxyConfig(),
			remoteAddr: "10.1.2.3:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"  "}},
			wantErr:    ErrUnauthenticated,
		},
		"repeated user header": {
			cfg:        proxyConfig(),
			remoteAddr: "10.1.2.3:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"alice", "mallory"}},
			wantErr:    ErrUnauthenticated,
		},
		"correct secret": {
			cfg:        withSecret,
			remoteAddr: "192.168.1.1:4567",
			headers: map[string][]string{
				"X-Forwarded-User":        {"alice"},
				"X-Opencost-Proxy-Secret": {"s3cret"},
			},
			want: &Identity{User: "alice"},
		},
		"wrong secret": {
			cfg:        withSecret,
			remoteAddr: "192.168.1.1:4567",
			headers: map[string][]string{
				"X-Forwarded-User":        {"alice"},
				"X-Opencost-Proxy-Secret": {"guess"},
			},
			wantErr: ErrUntrustedSource,
		},
		"missing secret": {
			cfg:        withSecret,
			remoteAddr: "192.168.1.1:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"alice"}},
			wantErr:    ErrUntrustedSource,
		},
		"CIDR and secret both required": {
			cfg:        both,
			remoteAddr: "10.1.2.3:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"alice"}},
			wantErr:    ErrUntrustedSource,
		},
		"CIDR and secret both match": {
			cfg:        both,
			remoteAddr: "10.1.2.3:4567",
			headers: map[string][]string{
				"X-Forwarded-User":        {"alice"},
				"X-Opencost-Proxy-Secret": {"s3cret"},
			},
			want: &Identity{User: "alice"},
		},
		"IPv6 single address": {
			cfg:        Config{Mode: ModeProxy, UserHeader: "X-Forwarded-User", TrustedCIDRs: []string{"::1"}},
			remoteAddr: "[::1]:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"alice"}},
			want:       &Identity{User: "alice"},
		},
		"IPv6 link-local peer with zone": {
			cfg:        Config{Mode: ModeProxy, UserHeader: "X-Forwarded-User", TrustedCIDRs: []string{"fe80::/10"}},
			remoteAddr: "[fe80::1%eth0]:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"alice"}},
			want:       &Identity{User: "alice"},
		},
		"IPv6 zone outside trusted range": {
			cfg:        Config{Mode: ModeProxy, UserHeader: "X-Forwarded-User", TrustedCIDRs: []string{"fe80::/10"}},
			remoteAddr: "[2001:db8::1%eth0]:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"alice"}},
			wantErr:    ErrUntrustedSource,
		},
		"none mode ignores headers": {
			cfg:        Config{Mode: ModeNone},
			remoteAddr: "10.1.2.3:4567",
			headers:    map[string][]string{"X-Forwarded-User": {"alice"}},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			a, err := New(tt.cfg)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			r := httptest.NewRequest(http.MethodGet, "/me", nil)
			r.RemoteAddr = tt.remoteAddr
			for k, vs := range tt.headers {
				for _, v := range vs {
					r.Header.Add(k, v)
				}
			}

			got, err := a.Identify(r)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Identify() error = %v, want %v", err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Identify() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestIsAdmin(t *testing.T) {
	a, err := New(proxyConfig())
	if err != nil {
		t.Fatal(err)
	}
	if !a.IsAdmin(&Identity{User: "a", Groups: []string{"team-a", "opencost-admins"}}) {
		t.Error("member of admin group should be admin")
	}
	if a.IsAdmin(&Identity{User: "a", Groups: []string{"team-a"}}) {
		t.Error("non-member should not be admin")
	}
	if a.IsAdmin(nil) {
		t.Error("nil identity should not be admin")
	}
}

func TestMeHandler(t *testing.T) {
	type meBody struct {
		Code    int        `json:"code"`
		Data    MeResponse `json:"data"`
		Message string     `json:"message"`
	}

	tests := map[string]struct {
		cfg        Config
		remoteAddr string
		headers    map[string]string
		wantStatus int
		want       MeResponse
	}{
		"none mode": {
			cfg:        Config{},
			remoteAddr: "192.168.1.1:4567",
			wantStatus: http.StatusOK,
			want:       MeResponse{AuthMode: ModeNone, Groups: []string{}},
		},
		"admin user": {
			cfg:        proxyConfig(),
			remoteAddr: "10.1.2.3:4567",
			headers:    map[string]string{"X-Forwarded-User": "alice", "X-Forwarded-Groups": "opencost-admins"},
			wantStatus: http.StatusOK,
			want:       MeResponse{AuthMode: ModeProxy, User: "alice", Groups: []string{"opencost-admins"}, IsAdmin: true},
		},
		"user without groups": {
			cfg:        proxyConfig(),
			remoteAddr: "10.1.2.3:4567",
			headers:    map[string]string{"X-Forwarded-User": "bob"},
			wantStatus: http.StatusOK,
			want:       MeResponse{AuthMode: ModeProxy, User: "bob", Groups: []string{}},
		},
		"untrusted source": {
			cfg:        proxyConfig(),
			remoteAddr: "192.168.1.1:4567",
			headers:    map[string]string{"X-Forwarded-User": "alice", "X-Forwarded-Groups": "opencost-admins"},
			wantStatus: http.StatusUnauthorized,
		},
		"no user": {
			cfg:        proxyConfig(),
			remoteAddr: "10.1.2.3:4567",
			wantStatus: http.StatusUnauthorized,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			a, err := New(tt.cfg)
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			r := httptest.NewRequest(http.MethodGet, "/me", nil)
			r.RemoteAddr = tt.remoteAddr
			for k, v := range tt.headers {
				r.Header.Set(k, v)
			}
			w := httptest.NewRecorder()

			a.MeHandler()(w, r, nil)

			if w.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body %s", w.Code, tt.wantStatus, w.Body.String())
			}
			if got := w.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
			var body meBody
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			if tt.wantStatus != http.StatusOK {
				if body.Data.User != "" {
					t.Errorf("error response leaked user %q", body.Data.User)
				}
				return
			}
			if !reflect.DeepEqual(body.Data, tt.want) {
				t.Errorf("data = %+v, want %+v", body.Data, tt.want)
			}
		})
	}
}
