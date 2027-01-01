package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadFile_ErrorsDoNotCarryFileContent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key.json")
	// malformed key file: a missing colon after the second field
	content := `{"type":"service_account","private_key":"-----BEGIN PRIVATE KEY-----\nSUPERSECRETKEYMATERIAL","x" 1}`
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}

	var key map[string]string
	err := loadFile(path, &key)
	if err == nil {
		t.Fatal("expected a decode error")
	}
	if strings.Contains(err.Error(), "SUPERSECRET") {
		t.Errorf("error leaks the file content: %s", err)
	}

	// a valid file and a missing file still behave as before
	if err := os.WriteFile(path, []byte(`{"type":"service_account"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := loadFile(path, &key); err != nil || key["type"] != "service_account" {
		t.Errorf("valid file: key=%v err=%v", key, err)
	}
	if err := loadFile(filepath.Join(t.TempDir(), "missing.json"), &key); err != nil {
		t.Errorf("missing file must not be an error, got %s", err)
	}
}
