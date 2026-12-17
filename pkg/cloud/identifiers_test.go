package cloud

import (
	"regexp"
	"strings"
	"testing"
)

func TestValidateIdentifier(t *testing.T) {
	rx := regexp.MustCompile(`^[a-z]{1,8}$`)

	if err := ValidateIdentifier("name", "abc", rx); err != nil {
		t.Errorf("valid value rejected: %v", err)
	}

	untrusted := "x`; DROP TABLE t; --" + strings.Repeat("z", 100)
	err := ValidateIdentifier("name", untrusted, rx)
	if err == nil {
		t.Fatal("invalid value accepted")
	}
	if !strings.Contains(err.Error(), "invalid name") {
		t.Errorf("error %q does not name the field", err)
	}
	if strings.Contains(err.Error(), "DROP") {
		t.Errorf("error %q echoes the untrusted value", err)
	}
}
