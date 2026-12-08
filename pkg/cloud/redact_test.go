package cloud

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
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
