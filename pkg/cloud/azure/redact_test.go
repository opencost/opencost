package azure

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// The scrubbing itself is tested in pkg/cloud; these check that the Azure package is wired to it.
func TestRedactURL_UsesSharedScrubber(t *testing.T) {
	got := redactURL("https://acct.blob.core.windows.net/c/f.csv?sv=2021-08-06&sig=abc123XYZ")
	require.NotContains(t, got, "abc123XYZ")
}

func TestSanitizeError_UsesSharedScrubber(t *testing.T) {
	const secret = "fake~client.secret_0123456789"
	err := fmt.Errorf("auth failed for %s: %w", secret, context.Canceled)

	got := sanitizeError(err, secret)
	require.NotContains(t, got.Error(), secret)
	require.True(t, errors.Is(got, context.Canceled), "the error chain must survive sanitizing")
	require.NoError(t, sanitizeError(nil))
}
