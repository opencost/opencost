package costmodel

import "github.com/opencost/opencost/pkg/cloud"

// RedactSecrets returns s with credential-looking material (private key blocks, client secrets,
// account keys, SAS tokens, bearer tokens, AWS access keys, ...) replaced by REDACTED. Provider
// errors can embed the credentials they were configured with, so anything in the handler layer
// that writes such an error to an HTTP response or a log line should pass it through here first.
// It is a best-effort scrubber, not a substitute for keeping secrets out of errors; the patterns
// are shared with the cloud packages (see cloud.RedactText).
func RedactSecrets(s string) string {
	return cloud.RedactText(s)
}
