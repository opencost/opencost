package cloud

import (
	"fmt"
	"regexp"
)

// ValidateIdentifier reports whether value matches the allowlist rx. kind names the field in the error message.
// The value is deliberately not echoed: it is untrusted and may be arbitrarily long.
func ValidateIdentifier(kind, value string, rx *regexp.Regexp) error {
	if !rx.MatchString(value) {
		return fmt.Errorf("invalid %s: must match %s", kind, rx.String())
	}
	return nil
}
