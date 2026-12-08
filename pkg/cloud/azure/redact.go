package azure

import (
	"net/url"
	"regexp"
	"strings"

	"github.com/opencost/opencost/pkg/cloud"
)

// sensitiveQueryKeys are query parameters that carry credentials: the storage
// SAS token fields (account, service and user-delegation SAS), plus the
// generic names used by OAuth style endpoints.
var sensitiveQueryKeys = map[string]struct{}{
	"sig": {}, "se": {}, "st": {}, "sp": {}, "sv": {}, "sr": {}, "spr": {}, "sip": {},
	"si": {}, "ss": {}, "srt": {}, "skoid": {}, "sktid": {}, "skt": {}, "ske": {},
	"sks": {}, "skv": {}, "saoid": {}, "suoid": {}, "scid": {}, "sdd": {}, "ses": {},
	"tn": {}, "access_token": {}, "client_secret": {}, "client_assertion": {},
	"password": {}, "accountkey": {}, "sharedaccesssignature": {}, "sas_token": {},
}

var (
	// urlInTextRe finds URLs embedded in free text such as error messages.
	urlInTextRe = regexp.MustCompile(`(?i)https?://[^\s"'<>\\^|{}` + "`" + `]+`)
	// querySecretRe finds key=value pairs for sensitive keys outside of a
	// well formed URL (for example a bare query string or a connection string).
	querySecretRe = regexp.MustCompile(`(?i)(\\u0026|&amp;|[?&;\s"'(]|^)(` +
		`sig|se|st|sp|sv|sr|spr|sip|si|ss|srt|skoid|sktid|skt|ske|sks|skv|saoid|suoid|scid|sdd|ses|tn|` +
		`access_token|client_secret|client_assertion|password|accountkey|sharedaccesssignature|sas_token` +
		`)=[^&;\s"')]*`)
	// authHeaderRe finds Authorization header values in any scheme.
	authHeaderRe = regexp.MustCompile(`(?i)(authorization["']?\s*[:=]\s*)(?:(?:bearer|basic|sharedkeylite|sharedkey)\s+)?[^\s,;"']+`)
	// bearerRe finds bearer tokens that appear without their header name.
	bearerRe = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9\-._~+/]+=*`)
	// jwtRe finds JSON web tokens, which is the shape of Azure AD access tokens.
	jwtRe = regexp.MustCompile(`eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]*`)
	// jsonSecretRe finds credential members of JSON bodies.
	jsonSecretRe = regexp.MustCompile(`(?i)("(?:client_secret|access_token|refresh_token|id_token|password|accountkey|sig)"\s*:\s*")[^"]*(")`)
)

// redactURL blanks the credentials of a URL: sensitive query parameter values
// (SAS tokens) and any password in the userinfo. If raw does not parse, the
// text is scrubbed with the pattern based redaction instead.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return scrubText(raw)
	}
	changed := false
	if u.User != nil {
		if _, ok := u.User.Password(); ok {
			u.User = url.UserPassword(u.User.Username(), cloud.Redacted)
			changed = true
		}
	}
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			if _, ok := sensitiveQueryKeys[strings.ToLower(k)]; ok {
				q.Set(k, cloud.Redacted)
				changed = true
			}
		}
		if changed {
			u.RawQuery = q.Encode()
		}
	}
	if !changed {
		return raw
	}
	return u.String()
}

// scrubText applies the pattern based redactions to free text.
func scrubText(s string) string {
	s = querySecretRe.ReplaceAllString(s, "${1}${2}="+cloud.Redacted)
	s = authHeaderRe.ReplaceAllString(s, "${1}"+cloud.Redacted)
	s = bearerRe.ReplaceAllString(s, "Bearer "+cloud.Redacted)
	s = jwtRe.ReplaceAllString(s, cloud.Redacted)
	s = jsonSecretRe.ReplaceAllString(s, "${1}"+cloud.Redacted+"${2}")
	return s
}

// redactText removes credentials from text that is about to be logged or
// returned to a caller. It redacts, in order: the exact secret values given
// (client secrets, access keys, SAS tokens), URL credentials, Authorization
// headers, bearer tokens and JSON credential members.
func redactText(s string, secrets ...string) string {
	for _, secret := range secrets {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, cloud.Redacted)
		}
	}
	s = urlInTextRe.ReplaceAllStringFunc(s, func(m string) string {
		// The URL regexp can swallow trailing punctuation from the sentence.
		trimmed := strings.TrimRight(m, ".,;:)]")
		return redactURL(trimmed) + m[len(trimmed):]
	})
	return scrubText(s)
}

// redactedError carries the redacted text of an error. Unwrap still exposes the
// original so errors.Is and errors.As (for example context.Canceled) work, but
// anything that formats the error sees only the redacted message.
type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

// sanitizeError returns err unchanged when its message holds no credential,
// otherwise an error with the same type-wrapping and a redacted message. Use it
// on every error that is logged or returned to an API caller after the error
// came from a credentialed request.
func sanitizeError(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := redactText(msg, secrets...)
	if redacted == msg {
		return err
	}
	return &redactedError{msg: redacted, err: err}
}
