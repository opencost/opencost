package oracle

import (
	"encoding/json"
	"testing"

	"github.com/opencost/opencost/pkg/cloud"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSelectAuthorizerByType_OkeWorkloadIdentity(t *testing.T) {
	authorizer, err := SelectAuthorizerByType(OkeWorkloadIdentityAuthorizerType)
	require.NoError(t, err)
	assert.IsType(t, &OkeWorkloadIdentity{}, authorizer)

	_, err = SelectAuthorizerByType("invalid")
	require.Error(t, err)
}

func TestOkeWorkloadIdentity_MarshalJSON(t *testing.T) {
	data, err := json.Marshal(&OkeWorkloadIdentity{})
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(data, &decoded))
	assert.Equal(t, OkeWorkloadIdentityAuthorizerType, decoded[cloud.AuthorizerTypeProperty])
}

func TestOkeWorkloadIdentity_Configuration(t *testing.T) {
	identity := &OkeWorkloadIdentity{}
	require.NoError(t, identity.Validate())
	assert.True(t, identity.Equals(&OkeWorkloadIdentity{}))
	assert.False(t, identity.Equals(&RawConfigProvider{}))
	assert.IsType(t, &OkeWorkloadIdentity{}, identity.Sanitize())
}

func TestUsageApiConfiguration_UnmarshalOkeWorkloadIdentity(t *testing.T) {
	var config UsageApiConfiguration
	err := json.Unmarshal([]byte(`{"tenancyID":"ocid1.tenancy.test","region":"us-ashburn-1","authorizer":{"authorizerType":"OCIOkeWorkloadIdentity"}}`), &config)
	require.NoError(t, err)
	assert.IsType(t, &OkeWorkloadIdentity{}, config.Authorizer)
	require.NoError(t, config.Validate())
}

func TestUsageApiConfiguration_GetUsageApiClientReportsMissingWorkloadIdentity(t *testing.T) {
	t.Setenv("OCI_RESOURCE_PRINCIPAL_VERSION", "")
	config := &UsageApiConfiguration{
		TenancyID:  "ocid1.tenancy.test",
		Region:     "us-ashburn-1",
		Authorizer: &OkeWorkloadIdentity{},
	}

	_, err := config.GetUsageApiClient()
	require.Error(t, err)
	assert.ErrorContains(t, err, "failed to create oci config")
	assert.ErrorContains(t, err, "OCI_RESOURCE_PRINCIPAL_VERSION")
}
