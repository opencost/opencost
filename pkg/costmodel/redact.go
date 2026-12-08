package costmodel

import "regexp"

const redacted = "[REDACTED]"

// secretPatterns scrub credential material from text that is about to be written to an HTTP
// response or a log line. Provider errors can embed the credentials they were configured with
// (a GCP service account key, an Azure storage key or SAS token, an AWS access key, ...), so
// anything in the handler layer that surfaces such an error should pass it through
// RedactSecrets first. Each entry keeps the leading context ($1) and replaces the secret.
var secretPatterns = []struct {
	re   *regexp.Regexp
	repl string
}{
	// PEM private keys, including keys with JSON-escaped newlines and keys cut off before the END marker.
	{regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)`), redacted},
	// Authorization-style bearer tokens.
	{regexp.MustCompile(`(?i)(\bbearer\s+)[A-Za-z0-9\-._~+/]+=*`), "${1}" + redacted},
	// key=value / "key": "value" pairs (also JSON that was escaped into a string) for well-known secret names.
	{regexp.MustCompile(`(?i)((?:[\w.-]*(?:secret|password|passwd|token|private_?key|account_?key|access_?key|api_?key|sharedaccesssignature)[\w.-]*|\b(?:sas|sig)\b)[\\"']*\s*[:=]\s*[\\"']*)[^\s,;&}"'\\]+`), "${1}" + redacted},
	// Bare credentials that are recognisable by their shape alone.
	{regexp.MustCompile(`\b(?:AKIA|ASIA|AGPA|AIDA|AROA|ANPA)[A-Z0-9]{16}\b`), redacted},
	{regexp.MustCompile(`\bya29\.[A-Za-z0-9_\-]+`), redacted},
	{regexp.MustCompile(`\beyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]*`), redacted},
	// Azure SAS signature in a URL query string.
	{regexp.MustCompile(`(?i)([?&]sig=)[^&\s"']+`), "${1}" + redacted},
}

// RedactSecrets returns s with credential-looking material (private key blocks, client secrets,
// account keys, SAS tokens, bearer tokens, AWS access keys, ...) replaced by [REDACTED]. It is a
// best-effort scrubber for error text, not a substitute for keeping secrets out of errors.
func RedactSecrets(s string) string {
	for _, p := range secretPatterns {
		s = p.re.ReplaceAllString(s, p.repl)
	}
	return s
}
