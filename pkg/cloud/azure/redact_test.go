package azure

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Fake credentials used across the redaction tests. None is a real secret.
const (
	fakeSig    = "Zk3%2FfakeSASsignature%2BAbCd1234%3D"
	fakeSecret = "fake~client.secret_0123456789"
	fakeKey    = "ZmFrZS1hY2NvdW50LWtleS0wMTIzNDU2Nzg5"
)

func TestRedactURL(t *testing.T) {
	t.Run("SAS token", func(t *testing.T) {
		raw := "https://acct.blob.core.windows.net/c/pricesheet.csv?sv=2021-08-06&se=2030-01-01T00%3A00%3A00Z&sr=b&sp=r&sig=" + fakeSig
		got := redactURL(raw)
		require.NotContains(t, got, fakeSig)
		require.NotContains(t, got, "Zk3")
		require.NotContains(t, got, "2030")
		u, err := url.Parse(got)
		require.NoError(t, err)
		require.Equal(t, "acct.blob.core.windows.net", u.Host)
		require.Equal(t, "/c/pricesheet.csv", u.Path)
		for _, k := range []string{"sig", "se", "sv", "sr", "sp"} {
			require.Equal(t, "REDACTED", u.Query().Get(k), k)
		}
	})
	t.Run("mixed case key", func(t *testing.T) {
		require.NotContains(t, redactURL("https://h/p?SIG=abc123&Se=def456"), "abc123")
		require.NotContains(t, redactURL("https://h/p?SIG=abc123&Se=def456"), "def456")
	})
	t.Run("userinfo password", func(t *testing.T) {
		got := redactURL("https://user:hunter2@host.example/p")
		require.NotContains(t, got, "hunter2")
		require.Contains(t, got, "user")
	})
	t.Run("URL without credentials is returned untouched", func(t *testing.T) {
		raw := "https://prices.azure.com/api/retail/prices?$skip=0&$filter=armRegionName%20eq%20%27eastus%27"
		require.Equal(t, raw, redactURL(raw))
	})
	t.Run("unparseable URL is scrubbed", func(t *testing.T) {
		got := redactURL("https://h/p?sig=abc123&x=%zz")
		require.NotContains(t, got, "abc123")
	})
}

func TestRedactText(t *testing.T) {
	cases := map[string]struct {
		in      string
		secrets []string
		absent  []string
	}{
		"url in a Go net error": {
			in:     `Get "https://acct.blob.core.windows.net/c/f.csv?se=2030&sig=` + fakeSig + `": dial tcp: lookup failed`,
			absent: []string{fakeSig, "Zk3"},
		},
		"url followed by punctuation": {
			in:     "failed fetching https://acct.blob.core.windows.net/f?sig=abc123XYZ.",
			absent: []string{"abc123XYZ"},
		},
		"json escaped ampersand": {
			in:     `{"url":"https://h/p?sv=1\u0026sig=abc123XYZ\u0026se=2030"}`,
			absent: []string{"abc123XYZ"},
		},
		"html escaped ampersand": {
			in:     "download https://h/p?sv=1&amp;sig=abc123XYZ&amp;se=2030 failed",
			absent: []string{"abc123XYZ"},
		},
		"bare query string": {
			in:     "bad request: sig=abc123XYZ&se=2030-01-01",
			absent: []string{"abc123XYZ", "2030-01-01"},
		},
		"authorization header bearer": {
			in:     "request headers: Authorization: Bearer abcDEF123456.token-value",
			absent: []string{"abcDEF123456"},
		},
		"authorization header shared key": {
			in:     "Authorization: SharedKey acct:" + fakeKey + "==",
			absent: []string{fakeKey},
		},
		"authorization header lower case": {
			in:     "authorization=Basic dXNlcjpwYXNz",
			absent: []string{"dXNlcjpwYXNz"},
		},
		"authorization json member": {
			in:     `{"Authorization":"Bearer abcDEF123456"}`,
			absent: []string{"abcDEF123456"},
		},
		"bearer token without header": {
			in:     "token Bearer abcDEF123456 rejected",
			absent: []string{"abcDEF123456"},
		},
		"jwt": {
			in:     "access token eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.c2lnbmF0dXJl was rejected",
			absent: []string{"eyJhbGciOiJSUzI1NiJ9", "c2lnbmF0dXJl"},
		},
		"json credential members": {
			in:     `{"client_secret":"` + fakeSecret + `","access_token":"tok123456","note":"keep"}`,
			absent: []string{fakeSecret, "tok123456"},
		},
		"connection string": {
			in:     "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=" + fakeKey + ";EndpointSuffix=core.windows.net",
			absent: []string{fakeKey},
		},
		"exact secret anywhere": {
			in:      "AADSTS7000215: invalid client secret " + fakeSecret + " for app",
			secrets: []string{fakeSecret},
			absent:  []string{fakeSecret},
		},
		"exact secret repeated": {
			in:      fakeSecret + " and again " + fakeSecret,
			secrets: []string{fakeSecret},
			absent:  []string{fakeSecret},
		},
		"userinfo password": {
			in:     "proxy https://user:hunter2@proxy.example:3128 refused",
			absent: []string{"hunter2"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := redactText(tc.in, tc.secrets...)
			for _, a := range tc.absent {
				require.NotContains(t, got, a)
			}
			require.Contains(t, got, "REDACTED")
		})
	}

	t.Run("benign text is unchanged", func(t *testing.T) {
		in := `unexpected HTTP status 404 from https://prices.azure.com/api/retail/prices?$skip=0 (case=1, design=2, best=3)`
		require.Equal(t, in, redactText(in))
	})
	t.Run("empty secret is ignored", func(t *testing.T) {
		require.Equal(t, "plain", redactText("plain", ""))
	})
}

func TestSanitizeError(t *testing.T) {
	require.NoError(t, sanitizeError(nil))

	t.Run("clean error is returned as is", func(t *testing.T) {
		err := errors.New("boom")
		require.Same(t, err, sanitizeError(err, fakeSecret))
	})

	t.Run("redacts and keeps the chain", func(t *testing.T) {
		inner := fmt.Errorf("Get \"https://acct.blob.core.windows.net/f?sig=%s\": %w", fakeSig, context.Canceled)
		wrapped := fmt.Errorf("downloading with secret %s: %w", fakeSecret, inner)
		got := sanitizeError(wrapped, fakeSecret)
		require.NotContains(t, got.Error(), fakeSig)
		require.NotContains(t, got.Error(), fakeSecret)
		require.True(t, errors.Is(got, context.Canceled))
		// wrapping the sanitized error further keeps it clean
		require.NotContains(t, fmt.Errorf("outer: %w", got).Error(), fakeSecret)
		require.NotContains(t, fmt.Sprintf("%v %+v %s", got, got, got), fakeSecret)
	})
}

func TestRedactedValuesNeverContainLeakPatterns(t *testing.T) {
	// Every redacted output must be free of the sensitive substrings, whatever the input shape.
	for _, in := range []string{
		"https://a.blob.core.windows.net/x?sig=" + fakeSig,
		"sig=" + fakeSig,
		strings.Repeat("x", 10) + "&sig=" + fakeSig + "&se=1",
	} {
		out := redactText(in)
		require.NotContains(t, out, "Zk3", in)
	}
}
