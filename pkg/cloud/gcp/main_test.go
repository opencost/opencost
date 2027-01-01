package gcp

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	coreenv "github.com/opencost/opencost/core/pkg/env"
)

// TestMain keeps every test in this package away from the machine it runs on.
//
// GOOGLE_APPLICATION_CREDENTIALS names a file that does not exist, so Google's
// Application Default Credentials lookup stops there with an error instead of
// falling through to the developer's gcloud login or a metadata server.
//
// CONFIG_PATH names a folder that does not exist, so no test can read or write
// the default config folder (/var/configs). A test that needs a writable config
// folder sets its own with t.Setenv.
func TestMain(m *testing.M) {
	root, err := os.MkdirTemp("", "opencost-gcp-test-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "creating test folder: %v\n", err)
		os.Exit(1)
	}
	missing := filepath.Join(root, "missing")
	for key, value := range map[string]string{
		"GOOGLE_APPLICATION_CREDENTIALS": filepath.Join(missing, "service-key.json"),
		coreenv.ConfigPathEnvVar:         missing,
	} {
		if err := os.Setenv(key, value); err != nil {
			fmt.Fprintf(os.Stderr, "setting %s: %v\n", key, err)
			os.Exit(1)
		}
	}

	code := m.Run()
	os.RemoveAll(root)
	os.Exit(code)
}
