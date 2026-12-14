package cloud

import (
	"encoding/json"
	"net/url"
	"regexp"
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

// sensitiveQueryKeys are query parameters that carry credentials: the storage SAS token fields (account,
// service and user-delegation SAS), plus the generic names used by OAuth style endpoints.
var sensitiveQueryKeys = map[string]struct{}{
	"sig": {}, "se": {}, "st": {}, "sp": {}, "sv": {}, "sr": {}, "spr": {}, "sip": {},
	"si": {}, "ss": {}, "srt": {}, "skoid": {}, "sktid": {}, "skt": {}, "ske": {},
	"sks": {}, "skv": {}, "saoid": {}, "suoid": {}, "scid": {}, "sdd": {}, "ses": {},
	"tn": {}, "access_token": {}, "client_secret": {}, "client_assertion": {},
	"password": {}, "accountkey": {}, "sharedaccesssignature": {}, "sas_token": {},
}

// secretKeyRx matches the name and separator of key=value and "key": "value" pairs for credential names,
// including JSON that was escaped into a string one or more times. The value that follows is found by
// credentialValueEnd, so values with spaces, semicolons, ampersands or escaped characters are removed completely.
//
// Keys are matched as whole names, not as substrings, so diagnostics such as next_page_token=abc or
// "tokens: 5" are left alone. Names that are credentials by themselves (secret, password, api key, ...)
// may carry a prefix (AZURE_CLIENT_SECRET, db.password); the generic names token, sig and sas must stand alone.
var secretKeyRx = func() *regexp.Regexp {
	strong := `[\w.-]*(?:secret|password|passwd|passphrase|private[-_]?key(?:[-_]?id)?|account[-_]?key|access[-_]?key|` +
		`api[-_]?key|access[-_]?token|refresh[-_]?token|id[-_]?token|auth[-_]?token|sas[-_]?token|` +
		`shared[-_]?access[-_]?signature|connection[-_]?string)`
	weak := `(?:^|[^\w.-])(?:token|sig|sas)`
	return regexp.MustCompile(`(?i)(?:` + strong + `|` + weak + `)[\\"']*\s*[:=]\s*`)
}()

// authHeaderKeyRx matches the name and separator of an Authorization header, in a header dump, a JSON member or a
// logged map.
var authHeaderKeyRx = regexp.MustCompile(`(?i)authorization[\\"']*\s*[:=]\s*`)

// Unquoted values end at whitespace or a delimiter. An unquoted Authorization value is either a scheme followed by
// a comma-separated list of auth parameters, some of them quoted (Digest, AWS4-HMAC-SHA256), which is taken whole, a
// quoted parameter that was cut off included; or a scheme followed by a single credential (Bearer, Basic,
// SharedKey), which ends at whitespace or a delimiter.
var (
	unquotedSecretValueRx = regexp.MustCompile(`^[^\s,;&}"'\\]+`)
	unquotedAuthValueRx   = func() *regexp.Regexp {
		param := `[\w.-]+\s*=\s*(?:"(?:[^"\\]|\\.)*(?:"|$)|[^\s,"]+)`
		return regexp.MustCompile(`(?i)^(?:` +
			`[A-Za-z][\w.-]*\s+` + param + `(?:\s*,\s*` + param + `)*` +
			`|(?:(?:bearer|basic|sharedkeylite|sharedkey|negotiate)\s+)?[^\s,;"'\\]+` +
			`)`)
	}()
)

// redactValues replaces the value after every match of keyRx in s with Redacted. A value that cannot be found (the
// key is followed by nothing that looks like a value) is left alone.
func redactValues(s string, keyRx, unquoted *regexp.Regexp) string {
	var b strings.Builder
	pos := 0
	for _, loc := range keyRx.FindAllStringIndex(s, -1) {
		if loc[0] < pos {
			continue // the key is inside a value that was already removed
		}
		end := credentialValueEnd(s, loc[1], unquoted)
		if end == loc[1] {
			continue
		}
		b.WriteString(s[pos:loc[1]])
		b.WriteString(Redacted)
		pos = end
	}
	if pos == 0 {
		return s
	}
	b.WriteString(s[pos:])
	return b.String()
}

// credentialValueEnd returns the end of the value that starts at i: a double-quoted string at any JSON encoding
// depth, a single-quoted string, a bracketed list (the %v form of an http.Header value), or an unquoted run matched
// by unquoted. A quoted or bracketed value that is never closed, as in an error message that was cut off, runs to
// the end of s. It returns i when no value starts there.
func credentialValueEnd(s string, i int, unquoted *regexp.Regexp) int {
	if i >= len(s) {
		return i
	}
	j := i
	for j < len(s) && s[j] == '\\' {
		j++
	}
	if j < len(s) && s[j] == '"' {
		return doubleQuotedEnd(s, j+1, j-i)
	}
	switch s[i] {
	case '\'':
		for p := i + 1; p < len(s); p++ {
			switch s[p] {
			case '\\':
				p++
			case '\'':
				return p + 1
			}
		}
		return len(s)
	case '[':
		if k := strings.IndexByte(s[i:], ']'); k >= 0 {
			return i + k + 1
		}
		return len(s)
	}
	if loc := unquoted.FindStringIndex(s[i:]); loc != nil {
		return i + loc[1]
	}
	return i
}

// doubleQuotedEnd returns the position just past the quote that closes a string whose opening quote was preceded by
// depth backslashes and whose content starts at p.
//
// Each JSON encoding turns a backslash into two and a quote into \", so a run of r backslashes before a quote
// becomes 2r+1. At the first depth (no backslashes before the opening quote) the closing quote is the one preceded
// by an even run; by induction, when the opening quote is preceded by depth = 2^(n-1)-1 backslashes, the closing
// quote is the one whose run is congruent to depth modulo 2^n. A quote that belongs to the value itself, or an
// escaped backslash just before the closing quote, has a different run, at every depth.
func doubleQuotedEnd(s string, p, depth int) int {
	modulus := 2 * (depth + 1)
	run := 0
	for ; p < len(s); p++ {
		switch s[p] {
		case '\\':
			run++
		case '"':
			if run >= depth && (run-depth)%modulus == 0 {
				return p + 1
			}
			run = 0
		default:
			run = 0
		}
	}
	return len(s)
}

var (
	// pemKeyRx matches PEM private keys, including keys with JSON-escaped newlines and keys cut off before the END marker.
	pemKeyRx = regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)`)
	// awsKeyIDRx matches AWS access key IDs, which are recognisable by their prefix.
	awsKeyIDRx = regexp.MustCompile(`\b(?:AKIA|ASIA|AGPA|AIDA|AROA|ANPA)[A-Z0-9]{16}\b`)
	// googleTokenRx matches Google OAuth access tokens.
	googleTokenRx = regexp.MustCompile(`\bya29\.[A-Za-z0-9_\-]+`)
	// urlInTextRe finds URLs embedded in free text such as error messages.
	urlInTextRe = regexp.MustCompile(`(?i)https?://[^\s"'<>\\^|{}` + "`" + `]+`)
	// querySecretRe finds key=value pairs for sensitive keys outside of a well formed URL (for example a bare
	// query string or a connection string).
	querySecretRe = regexp.MustCompile(`(?i)(\\u0026|&amp;|[?&;\s"'(]|^)(` +
		`sig|se|st|sp|sv|sr|spr|sip|si|ss|srt|skoid|sktid|skt|ske|sks|skv|saoid|suoid|scid|sdd|ses|tn|` +
		`access_token|client_secret|client_assertion|password|accountkey|sharedaccesssignature|sas_token` +
		`)=[^&;\s"')]*`)
	// bearerRe finds bearer tokens that appear without their header name.
	bearerRe = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9\-._~+/]+=*`)
	// jwtRe finds JSON web tokens, which is the shape of Azure AD access tokens.
	jwtRe = regexp.MustCompile(`eyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]*`)
)

// RedactURL blanks the credentials of a URL: sensitive query parameter values (SAS tokens) and any password in the
// userinfo. If raw does not parse, the text is scrubbed with the pattern based redaction instead.
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return scrubText(raw)
	}
	changed := false
	if u.User != nil {
		if _, ok := u.User.Password(); ok {
			u.User = url.UserPassword(u.User.Username(), Redacted)
			changed = true
		}
	}
	if u.RawQuery != "" {
		q := u.Query()
		for k := range q {
			if _, ok := sensitiveQueryKeys[strings.ToLower(k)]; ok {
				q.Set(k, Redacted)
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
	s = pemKeyRx.ReplaceAllString(s, Redacted)
	s = redactValues(s, authHeaderKeyRx, unquotedAuthValueRx)
	s = bearerRe.ReplaceAllString(s, "Bearer "+Redacted)
	// Quoted values must be taken whole before the query-string pattern, which stops at a quote.
	s = redactValues(s, secretKeyRx, unquotedSecretValueRx)
	s = querySecretRe.ReplaceAllString(s, "${1}${2}="+Redacted)
	s = jwtRe.ReplaceAllString(s, Redacted)
	s = awsKeyIDRx.ReplaceAllString(s, Redacted)
	s = googleTokenRx.ReplaceAllString(s, Redacted)
	return s
}

// RedactText removes credentials from text that is about to be logged or returned to a caller. It redacts, in
// order: the exact secret values given (client secrets, access keys, SAS tokens), URL credentials, private key
// blocks, Authorization headers, bearer tokens, key=value pairs for credential names, and tokens that are
// recognisable by their shape. It is a best-effort scrubber for error text, not a substitute for keeping secrets
// out of errors.
func RedactText(s string, secrets ...string) string {
	for _, secret := range secrets {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, Redacted)
		}
	}
	s = urlInTextRe.ReplaceAllStringFunc(s, func(m string) string {
		// The URL regexp can swallow trailing punctuation from the sentence.
		trimmed := strings.TrimRight(m, ".,;:)]")
		return RedactURL(trimmed) + m[len(trimmed):]
	})
	return scrubText(s)
}

// SanitizeError returns err unchanged when its message holds no credential, otherwise an error with the same
// type-wrapping and a redacted message (see RedactText). Unwrap still exposes the original so errors.Is and
// errors.As (for example context.Canceled) work, but anything that formats the error sees only the redacted
// message. Use it on every error that is logged or returned to an API caller after the error came from a
// credentialed request.
func SanitizeError(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := RedactText(msg, secrets...)
	if redacted == msg {
		return err
	}
	return &redactedError{msg: redacted, err: err}
}
