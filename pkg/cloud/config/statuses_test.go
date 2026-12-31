package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFileControllerStorage_LoadErrorsDoNotCarryCredentials(t *testing.T) {
	cases := map[string]string{
		"malformed outer json": `{"1":{"k":{"source":1,"key":"k","active":true,"valid":true,"configType":"s3","config":{"authorizer":{"authorizerType":"AWSAccessKey","id":"AKIDFAKE","secret":"SUPERSECRETACCESSKEY"}},"x" 1}}}`,
		"malformed s3 config":  `{"1":{"k":{"source":1,"key":"k","active":true,"valid":true,"configType":"s3","config":{"bucket":123,"authorizer":{"authorizerType":"AWSAccessKey","id":"AKIDFAKE","secret":"SUPERSECRETACCESSKEY"}}}}}`,
		"malformed gcp config": `{"1":{"k":{"source":1,"key":"k","active":true,"valid":true,"configType":"bigquery","config":{"projectID":"p","dataset":"d","table":"t","authorizer":{"authorizerType":"GCPServiceAccountKey","key":{"private_key":"SUPERSECRETPRIVATEKEY","n":5}}}}}}`,
		"unknown config type":  `{"1":{"k":{"source":1,"key":"k","active":true,"valid":true,"configType":"unknown","config":{"secret":"SUPERSECRETUNKNOWN"}}}}`,
	}

	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "statuses.json")
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}

			storage := &FileControllerStorage{path: path}
			_, err := storage.load()
			if err == nil {
				t.Fatalf("expected an error, got nil")
			}
			if strings.Contains(err.Error(), "SUPERSECRET") || strings.Contains(err.Error(), "bigger context") {
				t.Errorf("error leaks credentials: %s", err)
			}
		})
	}
}
