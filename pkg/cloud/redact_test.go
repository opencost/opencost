package cloud

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRedactSecrets(t *testing.T) {
	const apiKey = "AIzaSy-fake/key+with=chars"
	cause := errors.New("connection reset")

	cases := map[string]struct {
		err     error
		secrets []string
		leaks   []string
	}{
		"plain": {
			err:     fmt.Errorf("Get \"https://example.com/v1?key=%s\": %w", apiKey, cause),
			secrets: []string{apiKey},
			leaks:   []string{apiKey},
		},
		"query escaped": {
			err:     fmt.Errorf("Get \"https://example.com/v1?key=%s\": %w", url.QueryEscape(apiKey), cause),
			secrets: []string{apiKey},
			leaks:   []string{url.QueryEscape(apiKey)},
		},
		"json escaped multi line": {
			err:     fmt.Errorf("bad credentials: {\"private_key\":\"%s\"}", `-----BEGIN PRIVATE KEY-----\nABCDEF\n-----END PRIVATE KEY-----\n`),
			secrets: []string{"-----BEGIN PRIVATE KEY-----\nABCDEF\n-----END PRIVATE KEY-----\n"},
			leaks:   []string{"ABCDEF"},
		},
		"several secrets": {
			err:     errors.New("id key-id-123 and secret s3cr3t-value"),
			secrets: []string{"key-id-123", "", "s3cr3t-value"},
			leaks:   []string{"key-id-123", "s3cr3t-value"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := RedactSecrets(tc.err, tc.secrets...)
			for _, leak := range tc.leaks {
				if strings.Contains(got.Error(), leak) {
					t.Errorf("error still contains %q: %s", leak, got)
				}
			}
			if !strings.Contains(got.Error(), Redacted) {
				t.Errorf("expected %s marker in %s", Redacted, got)
			}
			if !errors.Is(got, tc.err) {
				t.Error("the original error must stay reachable")
			}
		})
	}

	if RedactSecrets(nil, "x") != nil {
		t.Error("nil must stay nil")
	}
	if got := RedactSecrets(cause, apiKey, ""); got != cause {
		t.Error("an error without secrets must be returned unchanged")
	}
	if got := RedactSecrets(cause); got != cause {
		t.Error("no secrets must return the error unchanged")
	}
}

// Fake credentials used across the redaction tests. None is a real secret.
const (
	redactFakeSig    = "Zk3%2FfakeSASsignature%2BAbCd1234%3D"
	redactFakeSecret = "fake~client.secret_0123456789"
	redactFakeKey    = "ZmFrZS1hY2NvdW50LWtleS0wMTIzNDU2Nzg5"
)

func TestRedactURL_SAS(t *testing.T) {
	t.Run("SAS token", func(t *testing.T) {
		raw := "https://acct.blob.core.windows.net/c/pricesheet.csv?sv=2021-08-06&se=2030-01-01T00%3A00%3A00Z&sr=b&sp=r&sig=" + redactFakeSig
		got := RedactURL(raw)
		require.NotContains(t, got, redactFakeSig)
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
		require.NotContains(t, RedactURL("https://h/p?SIG=abc123&Se=def456"), "abc123")
		require.NotContains(t, RedactURL("https://h/p?SIG=abc123&Se=def456"), "def456")
	})
	t.Run("userinfo password", func(t *testing.T) {
		got := RedactURL("https://user:hunter2@host.example/p")
		require.NotContains(t, got, "hunter2")
		require.Contains(t, got, "user")
	})
	t.Run("URL without credentials is returned untouched", func(t *testing.T) {
		raw := "https://prices.azure.com/api/retail/prices?$skip=0&$filter=armRegionName%20eq%20%27eastus%27"
		require.Equal(t, raw, RedactURL(raw))
	})
	t.Run("unparseable URL is scrubbed", func(t *testing.T) {
		got := RedactURL("https://h/p?sig=abc123&x=%zz")
		require.NotContains(t, got, "abc123")
	})
}

func TestRedactText_Cases(t *testing.T) {
	cases := map[string]struct {
		in      string
		secrets []string
		absent  []string
	}{
		"url in a Go net error": {
			in:     `Get "https://acct.blob.core.windows.net/c/f.csv?se=2030&sig=` + redactFakeSig + `": dial tcp: lookup failed`,
			absent: []string{redactFakeSig, "Zk3"},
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
			in:     "Authorization: SharedKey acct:" + redactFakeKey + "==",
			absent: []string{redactFakeKey},
		},
		"authorization header lower case": {
			in:     "authorization=Basic dXNlcjpwYXNz",
			absent: []string{"dXNlcjpwYXNz"},
		},
		"authorization json member": {
			in:     `{"Authorization":"Bearer abcDEF123456"}`,
			absent: []string{"abcDEF123456"},
		},
		"authorization json member basic": {
			in:     `{"Authorization":"Basic dXNlcjpwYXNz"}`,
			absent: []string{"dXNlcjpwYXNz"},
		},
		"authorization json member shared key": {
			in:     `{"Authorization": "SharedKey acct:` + redactFakeKey + `=="}`,
			absent: []string{redactFakeKey},
		},
		"authorization single quoted": {
			in:     `map[Authorization:'Basic dXNlcjpwYXNz' Accept:'*/*']`,
			absent: []string{"dXNlcjpwYXNz"},
		},
		"authorization inside an escaped json string": {
			in:     `{"error":"{\"Authorization\":\"Basic dXNlcjpwYXNz\",\"Accept\":\"*/*\"}"}`,
			absent: []string{"dXNlcjpwYXNz"},
		},
		"authorization quoted value with a custom scheme": {
			in:     `{"Authorization":"Negotiate YIIabc123secretticket"}`,
			absent: []string{"YIIabc123secretticket"},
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
			in:     `{"client_secret":"` + redactFakeSecret + `","access_token":"tok123456","note":"keep"}`,
			absent: []string{redactFakeSecret, "tok123456"},
		},
		"connection string": {
			in:     "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=" + redactFakeKey + ";EndpointSuffix=core.windows.net",
			absent: []string{redactFakeKey},
		},
		"exact secret anywhere": {
			in:      "AADSTS7000215: invalid client secret " + redactFakeSecret + " for app",
			secrets: []string{redactFakeSecret},
			absent:  []string{redactFakeSecret},
		},
		"exact secret repeated": {
			in:      redactFakeSecret + " and again " + redactFakeSecret,
			secrets: []string{redactFakeSecret},
			absent:  []string{redactFakeSecret},
		},
		"userinfo password": {
			in:     "proxy https://user:hunter2@proxy.example:3128 refused",
			absent: []string{"hunter2"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := RedactText(tc.in, tc.secrets...)
			for _, a := range tc.absent {
				require.NotContains(t, got, a)
			}
			require.Contains(t, got, "REDACTED")
		})
	}

	t.Run("benign text is unchanged", func(t *testing.T) {
		in := `unexpected HTTP status 404 from https://prices.azure.com/api/retail/prices?$skip=0 (case=1, design=2, best=3)`
		require.Equal(t, in, RedactText(in))
	})
	t.Run("empty secret is ignored", func(t *testing.T) {
		require.Equal(t, "plain", RedactText("plain", ""))
	})
	t.Run("http.Header dumps", func(t *testing.T) {
		for name, in := range map[string]string{
			"basic":      `request failed: map[Authorization:[Basic dXNlcjpwYXNz] Accept:[*/*]]`,
			"shared key": `headers map[Authorization:[SharedKey acct:` + redactFakeKey + `==] X-Ms-Version:[2021-08-06]]`,
			"two values": `map[Authorization:[Bearer abcDEF123456 Basic dXNlcjpwYXNz]]`,
		} {
			got := RedactText(in)
			for _, secret := range []string{"dXNlcjpwYXNz", redactFakeKey, "abcDEF123456"} {
				require.NotContains(t, got, secret, name)
			}
			require.Contains(t, got, "REDACTED", name)
		}
		require.Contains(t, RedactText(`map[Authorization:[Basic dXNlcjpwYXNz] Accept:[*/*]]`), "Accept:[*/*]")
	})
	// Schemes whose credential is a list of auth parameters: every parameter is removed, quoted ones included.
	t.Run("raw headers with auth parameters", func(t *testing.T) {
		for name, tc := range map[string]struct{ in, secret, kept string }{
			"digest": {
				in:     `upstream rejected Authorization: Digest username="user", realm="x", nonce="abc", uri="/p", response="6629fae49393a05397450978507c4ef1" status=401`,
				secret: "6629fae49393a05397450978507c4ef1",
				kept:   "status=401",
			},
			"digest with a comma in a quoted value": {
				in:     `Authorization: Digest realm="a, b", response="6629fae49393a05397450978507c4ef1"` + "\nnext line",
				secret: "6629fae49393a05397450978507c4ef1",
				kept:   "next line",
			},
			"digest cut off inside a quoted value": {
				in:     `Authorization: Digest username="user", response="6629fae49393a0539745`,
				secret: "6629fae49393a0539745",
			},
			"aws sigv4": {
				in:     `Authorization: AWS4-HMAC-SHA256 Credential=EXAMPLEKEY/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=fe5f80f77d5fa3beca038a248ff027d0445342fe2855ddc963176630326f1024 failed`,
				secret: "fe5f80f77d5fa3beca038a248ff027d0445342fe2855ddc963176630326f1024",
				kept:   "failed",
			},
		} {
			got := RedactText(tc.in)
			require.NotContains(t, got, tc.secret, name)
			require.Contains(t, got, "Authorization: REDACTED", name)
			if tc.kept != "" {
				require.Contains(t, got, tc.kept, name)
			}
		}
	})
	t.Run("text around a quoted authorization value is kept", func(t *testing.T) {
		got := RedactText(`{"Authorization":"Basic dXNlcjpwYXNz","Accept":"*/*"}`)
		require.Contains(t, got, `"Accept":"*/*"`)
	})
}

// jsonString returns s encoded as a JSON string, quotes included, which is how an error that carries a JSON document
// ends up inside another JSON document.
func jsonString(t *testing.T, s string) string {
	t.Helper()
	b, err := json.Marshal(s)
	require.NoError(t, err)
	return string(b)
}

// Each encoding depth doubles the backslashes, so a quote that belongs to the value and the quote that closes it are
// told apart by the length of the backslash run before them, not by its presence.
func TestRedactText_NestedJSONEncodings(t *testing.T) {
	const secret = `abc"TAIL_SECRET with spaces`
	doc := `{"password":` + jsonString(t, secret) + `,"note":"keep me"}`
	header := `{"Authorization":` + jsonString(t, `Digest username="u", response="6629fae49393a05397450978507c4ef1"`) + `,"note":"keep me"}`
	backslashEnd := `{"password":` + jsonString(t, `abc\`) + `,"note":"keep me"}`

	for depth := 1; depth <= 4; depth++ {
		wrap := func(s string) string {
			for i := 1; i < depth; i++ {
				s = `{"error":` + jsonString(t, s) + `}`
			}
			return s
		}
		t.Run(fmt.Sprintf("depth %d", depth), func(t *testing.T) {
			got := RedactText(wrap(doc))
			require.NotContains(t, got, "TAIL_SECRET")
			require.NotContains(t, got, "with spaces")
			require.Contains(t, got, "keep me", "the member after the secret must survive")

			got = RedactText(wrap(header))
			require.NotContains(t, got, "6629fae49393a05397450978507c4ef1")
			require.Contains(t, got, "keep me")

			// A value ending in a backslash: the escaped backslash before the closing quote must not be read as an
			// escaped quote, or the redaction would swallow the next member.
			got = RedactText(wrap(backslashEnd))
			require.NotContains(t, got, "abc")
			require.Contains(t, got, "keep me")
		})
	}
}

// An error message cut off inside a quoted value (jsoniter excerpts its input) must not leak the rest of the value.
func TestRedactText_UnterminatedValues(t *testing.T) {
	for _, in := range []string{
		`decode error near {"password":"abc def`,
		`{\"client_secret\":\"abc def`,
		`map[Authorization:[Basic dXNlcjpwYXNz`,
		`password='abc def`,
	} {
		got := RedactText(in)
		require.NotContains(t, got, "abc", in)
		require.NotContains(t, got, "def", in)
		require.NotContains(t, got, "dXNlcjpwYXNz", in)
	}
}

func TestSanitizeError_Chain(t *testing.T) {
	require.NoError(t, SanitizeError(nil))

	t.Run("clean error is returned as is", func(t *testing.T) {
		err := errors.New("boom")
		require.Same(t, err, SanitizeError(err, redactFakeSecret))
	})

	t.Run("redacts and keeps the chain", func(t *testing.T) {
		inner := fmt.Errorf("Get \"https://acct.blob.core.windows.net/f?sig=%s\": %w", redactFakeSig, context.Canceled)
		wrapped := fmt.Errorf("downloading with secret %s: %w", redactFakeSecret, inner)
		got := SanitizeError(wrapped, redactFakeSecret)
		require.NotContains(t, got.Error(), redactFakeSig)
		require.NotContains(t, got.Error(), redactFakeSecret)
		require.True(t, errors.Is(got, context.Canceled))
		// wrapping the sanitized error further keeps it clean
		require.NotContains(t, fmt.Errorf("outer: %w", got).Error(), redactFakeSecret)
		require.NotContains(t, fmt.Sprintf("%v %+v %s", got, got, got), redactFakeSecret)
	})
}

func TestRedactedValuesNeverContainLeakPatterns(t *testing.T) {
	// Every redacted output must be free of the sensitive substrings, whatever the input shape.
	for _, in := range []string{
		"https://a.blob.core.windows.net/x?sig=" + redactFakeSig,
		"sig=" + redactFakeSig,
		strings.Repeat("x", 10) + "&sig=" + redactFakeSig + "&se=1",
	} {
		out := RedactText(in)
		require.NotContains(t, out, "Zk3", in)
	}
}

// Quoted credential values are removed through their closing quote, and credential names are matched as
// whole names so ordinary diagnostics are left alone.
func TestRedactText_KeyValuePairs(t *testing.T) {
	redactedCases := map[string]struct{ in, secret, keep string }{
		"double quoted with a space":    {`{"password":"first second"}`, "second", ""},
		"double quoted with delimiters": {`password="a;b&c d" host=h1`, "c d", "host=h1"},
		"escaped quote inside":          {`{"client_secret":"abc\"def ghi","tenant":"t"}`, "ghi", `"tenant":"t"`},
		"single quoted":                 {`secret='two words' next`, "words", "next"},
		"json inside a string":          {`got {\"password\": \"first second\", \"id\": \"x\"}`, "second", `\"id\": \"x\"`},
		"prefixed name":                 {"AZURE_CLIENT_SECRET=hunter2-value other=1", "hunter2-value", "other=1"},
		"bare token key":                {"failed token=abc123 retry=1", "abc123", "retry=1"},
		"private key id":                {`{"private_key_id":"abcdef0123456789"}`, "abcdef0123456789", ""},
	}
	for name, tc := range redactedCases {
		t.Run(name, func(t *testing.T) {
			got := RedactText(tc.in)
			if strings.Contains(got, tc.secret) {
				t.Errorf("secret %q survived: %q", tc.secret, got)
			}
			if tc.keep != "" && !strings.Contains(got, tc.keep) {
				t.Errorf("%q should survive: %q", tc.keep, got)
			}
			if !strings.Contains(got, Redacted) {
				t.Errorf("expected a %s marker: %q", Redacted, got)
			}
			if RedactText(got) != got {
				t.Errorf("redaction is not idempotent: %q", got)
			}
		})
	}

	for _, benign := range []string{
		"listing failed: next_page_token=abc123 after 5 pages",
		"rate limited: tokens: 5, max_tokens=100, token_count=7",
		"design=2 assigned=3 signal=on",
		"secret_count: 3",
	} {
		if got := RedactText(benign); got != benign {
			t.Errorf("benign text was changed: %q -> %q", benign, got)
		}
	}
}
