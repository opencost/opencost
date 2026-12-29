package gcp

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/opencost/opencost/pkg/cloud"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSelectAuthorizerByType(t *testing.T) {
	tests := []struct {
		name           string
		authorizerType string
		expectError    bool
	}{
		{
			name:           "ServiceAccountKey type",
			authorizerType: ServiceAccountKeyAuthorizerType,
			expectError:    false,
		},
		{
			name:           "WorkloadIdentity type",
			authorizerType: WorkloadIdentityAuthorizerType,
			expectError:    false,
		},
		{
			name:           "Invalid type",
			authorizerType: "InvalidType",
			expectError:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			authorizer, err := SelectAuthorizerByType(tt.authorizerType)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, authorizer)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, authorizer)
			}
		})
	}
}

func TestServiceAccountKey_MarshalJSON(t *testing.T) {
	key := &ServiceAccountKey{
		Key: map[string]string{
			"type":       "service_account",
			"project_id": "test-project",
		},
	}

	data, err := json.Marshal(key)
	require.NoError(t, err)

	var result map[string]interface{}
	err = json.Unmarshal(data, &result)
	require.NoError(t, err)

	assert.Equal(t, ServiceAccountKeyAuthorizerType, result["authorizerType"])
	assert.NotNil(t, result["key"])
}

func TestServiceAccountKey_Validate(t *testing.T) {
	tests := []struct {
		name        string
		key         map[string]string
		expectError bool
	}{
		{
			name: "Valid key",
			key: map[string]string{
				"type": "service_account",
			},
			expectError: false,
		},
		{
			name:        "Nil key",
			key:         nil,
			expectError: true,
		},
		{
			name:        "Empty key",
			key:         map[string]string{},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			saKey := &ServiceAccountKey{Key: tt.key}
			err := saKey.Validate()

			if tt.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestServiceAccountKey_Equals(t *testing.T) {
	key1 := &ServiceAccountKey{
		Key: map[string]string{"type": "service_account"},
	}
	key2 := &ServiceAccountKey{
		Key: map[string]string{"type": "service_account"},
	}
	key3 := &ServiceAccountKey{
		Key: map[string]string{"type": "different"},
	}
	workloadIdentity := &WorkloadIdentity{}

	tests := []struct {
		name     string
		config1  cloud.Config
		config2  cloud.Config
		expected bool
	}{
		{
			name:     "Same keys",
			config1:  key1,
			config2:  key2,
			expected: true,
		},
		{
			name:     "Different keys",
			config1:  key1,
			config2:  key3,
			expected: false,
		},
		{
			name:     "Different types",
			config1:  key1,
			config2:  workloadIdentity,
			expected: false,
		},
		{
			name:     "Nil config",
			config1:  key1,
			config2:  nil,
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := tt.config1.Equals(tt.config2)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestServiceAccountKey_Sanitize(t *testing.T) {
	key := &ServiceAccountKey{
		Key: map[string]string{
			"type":        "service_account",
			"private_key": "secret-key",
		},
	}

	sanitized := key.Sanitize()
	require.NotNil(t, sanitized)

	saKey, ok := sanitized.(*ServiceAccountKey)
	require.True(t, ok)

	for _, value := range saKey.Key {
		assert.Equal(t, cloud.Redacted, value)
	}
}

func TestServiceAccountKey_CreateGCPClientOptions(t *testing.T) {
	tests := []struct {
		name        string
		key         map[string]string
		expectError bool
	}{
		{
			name: "Valid key",
			key: map[string]string{
				"type": "service_account",
			},
			expectError: false,
		},
		{
			name:        "Invalid key",
			key:         nil,
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			saKey := &ServiceAccountKey{Key: tt.key}
			options, err := saKey.CreateGCPClientOptions()

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, options)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, options)
				assert.Len(t, options, 1)
			}
		})
	}
}

func TestWorkloadIdentity_MarshalJSON(t *testing.T) {
	wi := &WorkloadIdentity{}

	data, err := json.Marshal(wi)
	require.NoError(t, err)

	var result map[string]interface{}
	err = json.Unmarshal(data, &result)
	require.NoError(t, err)

	assert.Equal(t, WorkloadIdentityAuthorizerType, result["authorizerType"])
}

func TestWorkloadIdentity_Validate(t *testing.T) {
	wi := &WorkloadIdentity{}
	err := wi.Validate()
	assert.NoError(t, err)
}

func TestWorkloadIdentity_Equals(t *testing.T) {
	wi1 := &WorkloadIdentity{}
	wi2 := &WorkloadIdentity{}
	saKey := &ServiceAccountKey{Key: map[string]string{"type": "service_account"}}

	tests := []struct {
		name     string
		config1  cloud.Config
		config2  cloud.Config
		expected bool
	}{
		{
			name:     "Same workload identity",
			config1:  wi1,
			config2:  wi2,
			expected: true,
		},
		{
			name:     "Different types",
			config1:  wi1,
			config2:  saKey,
			expected: false,
		},
		{
			name:     "Nil config",
			config1:  wi1,
			config2:  nil,
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := tt.config1.Equals(tt.config2)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestWorkloadIdentity_Sanitize(t *testing.T) {
	wi := &WorkloadIdentity{}
	sanitized := wi.Sanitize()

	_, ok := sanitized.(*WorkloadIdentity)
	assert.True(t, ok)
}

func TestWorkloadIdentity_CreateGCPClientOptions(t *testing.T) {
	wi := &WorkloadIdentity{}
	options, err := wi.CreateGCPClientOptions()

	assert.NoError(t, err)
	assert.NotNil(t, options)
	assert.Len(t, options, 0)
}

// fakeServiceAccountKey is a syntactically plausible key whose fields must never show up in an error or a log.
func fakeServiceAccountKey() map[string]string {
	return map[string]string{
		"type":           "service_account",
		"project_id":     "fake-project",
		"private_key_id": "0123456789abcdef0123456789abcdef01234567",
		"private_key":    "-----BEGIN PRIVATE KEY-----\nFAKEKEYLINEONE0123456789ABCDEF\nFAKEKEYLINETWO0123456789ABCDEF\n-----END PRIVATE KEY-----\n",
		"client_email":   "svc@fake-project.iam.gserviceaccount.com",
	}
}

func TestServiceAccountKey_secrets(t *testing.T) {
	key := &ServiceAccountKey{Key: fakeServiceAccountKey()}
	secrets := key.secrets()
	assert.Contains(t, secrets, key.Key["private_key"])
	assert.Contains(t, secrets, key.Key["private_key_id"])
	assert.Contains(t, secrets, "FAKEKEYLINEONE0123456789ABCDEF")
	assert.NotContains(t, secrets, "-----BEGIN PRIVATE KEY-----")
	assert.Len(t, secrets, 5) // private_key, private_key_id, two key lines, the whole document

	assert.Len(t, (&ServiceAccountKey{}).secrets(), 1) // only the empty document "null"
}

func TestBigQueryConfiguration_redact(t *testing.T) {
	key := fakeServiceAccountKey()
	cause := fmt.Errorf("bad credentials: %s / %s / {\"private_key\":%q}", key["private_key_id"], "FAKEKEYLINEONE0123456789ABCDEF", key["private_key"])

	bqc := &BigQueryConfiguration{Authorizer: &ServiceAccountKey{Key: key}}
	got := bqc.redact(cause)
	for _, secret := range []string{key["private_key_id"], "FAKEKEYLINEONE0123456789ABCDEF", "FAKEKEYLINETWO0123456789ABCDEF"} {
		assert.NotContains(t, got.Error(), secret)
	}
	assert.ErrorIs(t, got, cause)

	// other authorizers hold no key material and the error is passed through
	wi := &BigQueryConfiguration{Authorizer: &WorkloadIdentity{}}
	assert.Equal(t, cause, wi.redact(cause))
}

func TestBigQueryConfiguration_GetBigQueryClient_DoesNotLeakKey(t *testing.T) {
	key := fakeServiceAccountKey()
	bqc := &BigQueryConfiguration{
		ProjectID:  "fake-project",
		Dataset:    "ds",
		Table:      "tbl",
		Authorizer: &ServiceAccountKey{Key: key},
	}

	// The key is not a usable credential, so client creation or the first query fails. Whatever the
	// library reports must not contain the key.
	var errs []error
	_, err := bqc.GetBigQueryClient(context.Background())
	errs = append(errs, err)
	querier := &BigQueryQuerier{BigQueryConfiguration: *bqc}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = querier.Query(ctx, "SELECT 1")
	errs = append(errs, err)

	for _, err := range errs {
		if err == nil {
			continue
		}
		for _, secret := range key {
			if len(secret) < 16 {
				continue
			}
			assert.NotContains(t, err.Error(), secret)
		}
		assert.NotContains(t, err.Error(), "FAKEKEYLINEONE0123456789ABCDEF")
	}
}
