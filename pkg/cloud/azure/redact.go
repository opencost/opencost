package azure

import "github.com/opencost/opencost/pkg/cloud"

// redactURL blanks the credentials (SAS tokens, userinfo password) of a URL.
func redactURL(raw string) string { return cloud.RedactURL(raw) }

// sanitizeError redacts credentials, and the given secret values, from err while keeping its chain for
// errors.Is and errors.As. The scrubbing itself is shared with the rest of the cloud code in pkg/cloud.
func sanitizeError(err error, secrets ...string) error { return cloud.SanitizeError(err, secrets...) }
