package mcp

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/inferencecost"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeInferenceCostQuerier struct {
	gotReq *inferencecost.QueryRequest
	resp   *inferencecost.InferenceCostSet
	err    error
}

func (f *fakeInferenceCostQuerier) QueryTotal(_ context.Context, req *inferencecost.QueryRequest) (*inferencecost.InferenceCostSet, error) {
	f.gotReq = req
	return f.resp, f.err
}

func TestNewMCPServer_WithInferenceCostQuerier(t *testing.T) {
	fq := &fakeInferenceCostQuerier{}
	s := NewMCPServer(nil, nil, nil, WithInferenceCostQuerier(fq))
	require.NotNil(t, s)
	assert.Equal(t, fq, s.inferenceQuerier)

	// Nil option is ignored safely
	sNilOpt := NewMCPServer(nil, nil, nil, nil)
	assert.Nil(t, sNilOpt.inferenceQuerier)

	// Typed nil *inferencecost.QueryService should normalize to nil interface
	var typedNil *inferencecost.QueryService
	sTypedNil := NewMCPServer(nil, nil, nil, WithInferenceCostQuerier(typedNil))
	assert.Nil(t, sTypedNil.inferenceQuerier)

	// Untyped nil
	sUntypedNil := NewMCPServer(nil, nil, nil, WithInferenceCostQuerier(nil))
	assert.Nil(t, sUntypedNil.inferenceQuerier)
}

func TestQueryInferenceCosts_NilQuerier(t *testing.T) {
	s := NewMCPServer(nil, nil, nil)

	_, err := s.QueryInferenceCosts(context.Background(), &OpenCostQueryRequest{
		QueryType: InferenceCostQueryType,
		Window:    "24h",
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "INFERENCE_COST_ENABLED=true")
}

func TestQueryInferenceCosts_ValidationErrors(t *testing.T) {
	s := NewMCPServer(nil, nil, nil, WithInferenceCostQuerier(&fakeInferenceCostQuerier{}))

	tests := []struct {
		name    string
		req     *OpenCostQueryRequest
		wantErr string
	}{
		{
			name: "invalid window",
			req: &OpenCostQueryRequest{
				QueryType: InferenceCostQueryType,
				Window:    "not-a-window",
			},
			wantErr: "invalid 'window' parameter",
		},
		{
			name: "invalid costBasis",
			req: &OpenCostQueryRequest{
				QueryType:           InferenceCostQueryType,
				Window:              "24h",
				InferenceCostParams: &InferenceCostQuery{CostBasis: "bogus"},
			},
			wantErr: "invalid 'costBasis' parameter",
		},
		{
			name: "invalid aggregate",
			req: &OpenCostQueryRequest{
				QueryType:           InferenceCostQueryType,
				Window:              "24h",
				InferenceCostParams: &InferenceCostQuery{Aggregate: "unknown_dim"},
			},
			wantErr: "unsupported 'aggregate' dimension",
		},
		{
			name: "invalid filter",
			req: &OpenCostQueryRequest{
				QueryType:           InferenceCostQueryType,
				Window:              "24h",
				InferenceCostParams: &InferenceCostQuery{Filter: "bad_syntax"},
			},
			wantErr: "invalid 'filter' parameter",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.QueryInferenceCosts(context.Background(), tc.req)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestQueryInferenceCosts_CancelledContext(t *testing.T) {
	s := NewMCPServer(nil, nil, nil, WithInferenceCostQuerier(&fakeInferenceCostQuerier{}))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := s.QueryInferenceCosts(ctx, &OpenCostQueryRequest{
		QueryType: InferenceCostQueryType,
		Window:    "24h",
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestQueryInferenceCosts_QuerierError(t *testing.T) {
	fq := &fakeInferenceCostQuerier{err: errors.New("prometheus unavailable")}
	s := NewMCPServer(nil, nil, nil, WithInferenceCostQuerier(fq))

	_, err := s.QueryInferenceCosts(context.Background(), &OpenCostQueryRequest{
		QueryType: InferenceCostQueryType,
		Window:    "24h",
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "prometheus unavailable")
}

func TestProcessMCPRequest_InferenceCost_Success(t *testing.T) {
	start := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 4, 2, 0, 0, 0, 0, time.UTC)
	win := opencost.NewClosedWindow(start, end)

	fq := &fakeInferenceCostQuerier{
		resp: &inferencecost.InferenceCostSet{
			Window: win,
			InferenceCosts: map[string]*inferencecost.InferenceCostResponse{
				"llama-3-70b:ml-prod": {
					Properties: inferencecost.InferenceCostAPIProperties{
						ModelName:    "llama-3-70b",
						ModelVersion: "v1",
						Namespace:    "ml-prod",
						Cluster:      "cluster-a",
						WorkloadType: "inference",
					},
					Window:                     win,
					CostBasis:                  inferencecost.CostBasisUsage,
					TotalCost:                  120.50,
					PromptTokens:               4_000_000,
					GenerationTokens:           1_000_000,
					TotalTokens:                5_000_000,
					CostPerMillionTokens:       24.10,
					InputCost:                  40.50,
					OutputCost:                 80.00,
					InputCostPerMillionTokens:  10.125,
					OutputCostPerMillionTokens: 80.00,
					CacheSavingsFraction:       0.35,
					AllocationMethod:           inferencecost.AllocationMethodComputeTime,
				},
				"nil-entry": nil,
			},
		},
	}

	s := NewMCPServer(nil, nil, nil, WithInferenceCostQuerier(fq))

	resp, err := s.ProcessMCPRequest(context.Background(), &MCPRequest{
		Query: &OpenCostQueryRequest{
			QueryType: InferenceCostQueryType,
			Window:    "2026-04-01T00:00:00Z,2026-04-02T00:00:00Z",
			InferenceCostParams: &InferenceCostQuery{
				CostBasis:  "usage",
				Aggregate:  "model_name,namespace",
				Accumulate: "hour",
				Filter:     `namespace:"ml-prod"`,
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, resp)

	// Verify parsed request forwarded to querier
	require.NotNil(t, fq.gotReq)
	assert.Equal(t, start, fq.gotReq.Start)
	assert.Equal(t, end, fq.gotReq.End)
	assert.Equal(t, inferencecost.CostBasisUsage, fq.gotReq.CostBasis)
	assert.Equal(t, []string{"model_name", "namespace"}, fq.gotReq.AggregateBy)
	assert.Equal(t, opencost.AccumulateOptionHour, fq.gotReq.Accumulate)
	assert.Equal(t, time.Hour, fq.gotReq.Step)

	// Verify transformed response
	icResp, ok := resp.Data.(*InferenceCostResponse)
	require.True(t, ok)
	require.NotNil(t, icResp.Window)
	assert.Equal(t, start, icResp.Window.Start)
	assert.Equal(t, end, icResp.Window.End)
	require.Len(t, icResp.InferenceCosts, 1)

	item := icResp.InferenceCosts["llama-3-70b:ml-prod"]
	require.NotNil(t, item)
	assert.Equal(t, "llama-3-70b", item.Properties.ModelName)
	assert.Equal(t, "v1", item.Properties.ModelVersion)
	assert.Equal(t, "ml-prod", item.Properties.Namespace)
	assert.Equal(t, "cluster-a", item.Properties.Cluster)
	assert.Equal(t, "inference", item.Properties.WorkloadType)
	assert.Equal(t, "usage", item.CostBasis)
	assert.InDelta(t, 120.50, item.TotalCost, 1e-9)
	assert.InDelta(t, 4_000_000, item.PromptTokens, 1e-9)
	assert.InDelta(t, 1_000_000, item.GenerationTokens, 1e-9)
	assert.InDelta(t, 5_000_000, item.TotalTokens, 1e-9)
	assert.InDelta(t, 24.10, item.CostPerMillionTokens, 1e-9)
	assert.InDelta(t, 40.50, item.InputCost, 1e-9)
	assert.InDelta(t, 80.00, item.OutputCost, 1e-9)
	assert.InDelta(t, 10.125, item.InputCostPerMillionTokens, 1e-9)
	assert.InDelta(t, 80.00, item.OutputCostPerMillionTokens, 1e-9)
	assert.InDelta(t, 0.35, item.CacheSavingsFraction, 1e-9)
	assert.Equal(t, string(inferencecost.AllocationMethodComputeTime), item.AllocationMethod)
}

func TestProcessMCPRequest_InferenceCost_SanitizesNonFiniteFloats(t *testing.T) {
	fq := &fakeInferenceCostQuerier{
		resp: &inferencecost.InferenceCostSet{
			InferenceCosts: map[string]*inferencecost.InferenceCostResponse{
				"m:ns": {
					CostPerMillionTokens: math.NaN(),
					CacheSavingsFraction: math.Inf(1),
				},
			},
		},
	}

	s := NewMCPServer(nil, nil, nil, WithInferenceCostQuerier(fq))

	resp, err := s.ProcessMCPRequest(context.Background(), &MCPRequest{
		Query: &OpenCostQueryRequest{
			QueryType: InferenceCostQueryType,
			Window:    "24h",
		},
	})
	require.NoError(t, err)
	icResp := resp.Data.(*InferenceCostResponse)
	item := icResp.InferenceCosts["m:ns"]
	require.NotNil(t, item)
	assert.Equal(t, 0.0, item.CostPerMillionTokens)
	assert.Equal(t, 0.0, item.CacheSavingsFraction)
}

func TestTransformInferenceCostSet_Nil(t *testing.T) {
	resp := transformInferenceCostSet(nil)
	require.NotNil(t, resp)
	assert.Empty(t, resp.InferenceCosts)
	assert.Nil(t, resp.Window)
}
