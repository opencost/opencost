package provider

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	coreenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/log"
	"github.com/opencost/opencost/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureCredentialWarnings redirects log output to a buffer and resets the once-per-process
// warning state for the duration of the test.
func captureCredentialWarnings(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := *log.GetLogger()
	logger := prev.Output(&buf)
	log.SetLogger(&logger)
	credentialWarnings = sync.Map{}
	t.Cleanup(func() {
		log.SetLogger(&prev)
		credentialWarnings = sync.Map{}
	})
	return &buf
}

func TestConfigWatcherForWarnsOnConfigMapCredentials(t *testing.T) {
	buf := captureCredentialWarnings(t)
	t.Setenv(coreenv.ConfigPathEnvVar, t.TempDir())

	cp := &CustomProvider{Config: NewProviderConfig(config.NewConfigFileManager(nil), "default.json")}
	watcher := ConfigWatcherFor(cp)

	const secret = "configmap-secret-value"
	data := map[string]string{
		"awsServiceKeySecret":     secret,
		"AlibabaServiceKeySecret": secret,
		"azureClientSecret":       "",
		"CPU":                     "0.5",
	}
	for range 3 {
		require.NoError(t, watcher.WatchFunc(watcher.ConfigMapName, data))
	}

	logs := buf.String()
	assert.Equal(t, 1, strings.Count(logs, "awsServiceKeySecret is set in the pricing ConfigMap"), logs)
	assert.Equal(t, 1, strings.Count(logs, "alibabaServiceKeySecret is set in the pricing ConfigMap"), logs)
	assert.Contains(t, logs, watcher.ConfigMapName)
	assert.NotContains(t, logs, "azureClientSecret is set", "an empty value must not warn")
	assert.NotContains(t, logs, secret, "the value must never be logged")

	// The value is still accepted.
	pricing, err := cp.GetConfig()
	require.NoError(t, err)
	assert.Equal(t, secret, pricing.AwsServiceKeySecret)
}

// TestConfigMapKeyMatchesUpdateFromMap checks that a ConfigMap key is matched to a credential
// field exactly when UpdateFromMap applies the key to that field.
func TestConfigMapKeyMatchesUpdateFromMap(t *testing.T) {
	for _, field := range credentialFields {
		keys := []string{
			field.key,
			strings.ToUpper(field.key[:1]) + field.key[1:],
			strings.ToLower(field.key),
			strings.ToUpper(field.key),
			field.key + "s",
			" " + field.key,
			"",
		}
		for _, key := range keys {
			t.Setenv(coreenv.ConfigPathEnvVar, t.TempDir())
			pc := NewProviderConfig(config.NewConfigFileManager(nil), "default.json")
			pricing, err := pc.UpdateFromMap(map[string]string{key: "value"})
			applied := err == nil && field.value(pricing) == "value"
			assert.Equal(t, applied, configMapKeyMatches(key, field.key), "key %q, field %s", key, field.key)
		}
	}
}

func TestProviderConfigWarnsOnConfigFileCredentials(t *testing.T) {
	buf := captureCredentialWarnings(t)
	dir := t.TempDir()
	t.Setenv(coreenv.ConfigPathEnvVar, dir)

	const secret = "file-secret-value"
	path := filepath.Join(dir, "azure.json")
	contents := []byte(`{"provider":"azure","azureClientSecret":"` + secret + `","alibabaServiceKeySecret":""}`)
	require.NoError(t, os.WriteFile(path, contents, 0o600))

	pc := NewProviderConfig(config.NewConfigFileManager(nil), "azure.json")
	pricing, err := pc.GetCustomPricingData()
	require.NoError(t, err)
	assert.Equal(t, secret, pricing.AzureClientSecret, "the value is still accepted")

	// A later change event re-reads the file; the warning is not repeated.
	pc.onConfigFileUpdated(config.ChangeTypeModified, contents)

	logs := buf.String()
	assert.Equal(t, 1, strings.Count(logs, "azureClientSecret is set in the pricing config file"), logs)
	assert.Contains(t, logs, path)
	assert.NotContains(t, logs, "alibabaServiceKeySecret is set", "an empty value must not warn")
	assert.NotContains(t, logs, secret, "the value must never be logged")
}

func TestProviderConfigWarnsOnImageDefaultCredentials(t *testing.T) {
	buf := captureCredentialWarnings(t)
	t.Setenv(coreenv.ConfigPathEnvVar, t.TempDir())
	// With no config file in the config path, loadConfig reads models/<file> relative to the
	// working directory.
	t.Chdir(t.TempDir())

	const secret = "models-secret-value"
	path := filepath.Join(closedSourceConfigMount, "alibaba.json")
	require.NoError(t, os.Mkdir(closedSourceConfigMount, 0o700))
	contents := []byte(`{"provider":"alibaba","alibabaServiceKeySecret":"` + secret + `"}`)
	require.NoError(t, os.WriteFile(path, contents, 0o600))

	pc := NewProviderConfig(config.NewConfigFileManager(nil), "alibaba.json")
	pricing, err := pc.GetCustomPricingData()
	require.NoError(t, err)
	assert.Equal(t, secret, pricing.AlibabaServiceKeySecret, "the value is still accepted")

	logs := buf.String()
	assert.Equal(t, 1, strings.Count(logs, "alibabaServiceKeySecret is set in the pricing config file"), logs)
	assert.Contains(t, logs, path)
	assert.NotContains(t, logs, secret, "the value must never be logged")
}

func TestProviderConfigNoCredentialWarningWithoutCredentials(t *testing.T) {
	buf := captureCredentialWarnings(t)
	dir := t.TempDir()
	t.Setenv(coreenv.ConfigPathEnvVar, dir)

	contents, err := os.ReadFile("../../../configs/aws.json")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "aws.json"), contents, 0o600))

	pc := NewProviderConfig(config.NewConfigFileManager(nil), "aws.json")
	_, err = pc.GetCustomPricingData()
	require.NoError(t, err)

	assert.NotContains(t, buf.String(), "is set in the pricing")
}
