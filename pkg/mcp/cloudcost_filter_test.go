package mcp

import (
	"context"
	"testing"

	"github.com/opencost/opencost/core/pkg/autocomplete"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/cloudcost"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingCloudQuerier struct {
	requests []cloudcost.QueryRequest
}

func (q *recordingCloudQuerier) Query(_ context.Context, request cloudcost.QueryRequest) (*opencost.CloudCostSetRange, error) {
	q.requests = append(q.requests, request)
	return &opencost.CloudCostSetRange{}, nil
}

func (q *recordingCloudQuerier) QueryCloudCostAutocomplete(context.Context, autocomplete.Request) (*autocomplete.Response, error) {
	return nil, nil
}

func TestQueryCloudCosts_FilterValidation(t *testing.T) {
	query := func(filter string) (*recordingCloudQuerier, error) {
		querier := &recordingCloudQuerier{}
		s := &MCPServer{cloudQuerier: querier}
		_, err := s.QueryCloudCosts(context.Background(), &OpenCostQueryRequest{
			QueryType:       CloudCostQueryType,
			Window:          "7d",
			CloudCostParams: &CloudCostQuery{Filter: filter},
		})
		return querier, err
	}

	for name, filter := range map[string]string{
		"unknown field": `servce:"Amazon EC2"`,
		"missing quote": `service:"Amazon EC2`,
		"no operator":   `service "Amazon EC2"`,
	} {
		t.Run(name, func(t *testing.T) {
			querier, err := query(filter)

			require.ErrorContains(t, err, "invalid cloud cost filter")
			assert.Empty(t, querier.requests, "an invalid filter must not run an unfiltered query")
		})
	}

	t.Run("valid filter reaches the querier", func(t *testing.T) {
		querier, err := query(`service:"Amazon EC2"`)

		require.NoError(t, err)
		require.Len(t, querier.requests, 1)
		assert.NotNil(t, querier.requests[0].Filter)
	})
}
