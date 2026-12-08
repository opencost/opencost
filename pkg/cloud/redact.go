package cloud

import (
	"encoding/json"
	"net/url"
	"strings"
)

// redactedError carries a message with secrets removed and keeps the original error reachable.
type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }

// Unwrap keeps the original error reachable for errors.Is and errors.As. Callers must not print what they find.
func (e *redactedError) Unwrap() error { return e.err }

// RedactSecrets returns err with every occurrence of the given secrets replaced by Redacted in its message,
// including the URL-escaped and JSON-escaped spellings, which is how an API key in a request URL or a private key
// in a JSON document shows up in an error. Empty secrets are ignored. err is returned as is when it carries none
// of them.
func RedactSecrets(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := msg
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		variants := []string{secret, url.QueryEscape(secret), url.PathEscape(secret)}
		if b, mErr := json.Marshal(secret); mErr == nil && len(b) >= 2 {
			variants = append(variants, string(b[1:len(b)-1]))
		}
		for _, v := range variants {
			redacted = strings.ReplaceAll(redacted, v, Redacted)
		}
	}
	if redacted == msg {
		return err
	}
	return &redactedError{msg: redacted, err: err}
}
