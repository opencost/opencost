package mcp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/cloudcost"
	"github.com/opencost/opencost/pkg/env"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeCostModel stands in for the cost model. A test sets only the method it expects to be called.
type fakeCostModel struct {
	allocations func(ctx context.Context) (*opencost.AllocationSetRange, error)
	assets      func() (*opencost.AssetSet, error)
}

func (f *fakeCostModel) QueryAllocationContext(ctx context.Context, _ opencost.Window, _ time.Duration, _ []string, _, _, _, _, _ bool, _ opencost.AccumulateOption, _ bool, _ string) (*opencost.AllocationSetRange, error) {
	return f.allocations(ctx)
}

func (f *fakeCostModel) ComputeAssets(_, _ time.Time) (*opencost.AssetSet, error) {
	return f.assets()
}

// blockingQuerier is a cloud cost querier that returns only once its context is done.
type blockingQuerier struct{ dummyQuerier }

func (*blockingQuerier) Query(ctx context.Context, _ cloudcost.QueryRequest) (*opencost.CloudCostSetRange, error) {
	return nil, waitUntilDone(ctx)
}

// waitUntilDone blocks until ctx is done. The timer makes a context that never ends fail the test instead of
// hanging it.
func waitUntilDone(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(10 * time.Second):
		return errors.New("context was not done after 10s")
	}
}

var (
	sampleStart = time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC)
	sampleEnd   = sampleStart.Add(time.Hour)
)

func sampleAllocations() *opencost.AllocationSetRange {
	return opencost.NewAllocationSetRange(opencost.NewAllocationSet(sampleStart, sampleEnd, &opencost.Allocation{
		Name:                   "pod-a",
		Start:                  sampleStart,
		End:                    sampleEnd,
		CPUCost:                2,
		CPUCoreHours:           1,
		CPUCoreRequestAverage:  1,
		CPUCoreUsageAverage:    0.5,
		RAMCost:                1,
		RAMByteHours:           2 << 30,
		RAMBytesRequestAverage: 2 << 30,
		RAMBytesUsageAverage:   1 << 30,
	}))
}

func sampleAssets() *opencost.AssetSet {
	window := opencost.NewClosedWindow(sampleStart, sampleEnd)
	node := opencost.NewNode("node-a", "cluster-a", "provider-a", sampleStart, sampleEnd, window)
	node.CPUCost = 3
	return opencost.NewAssetSet(sampleStart, sampleEnd, node)
}

func process(ctx context.Context, s *MCPServer, queryType QueryType) (*MCPResponse, error) {
	return s.ProcessMCPRequest(ctx, &MCPRequest{
		Query: &OpenCostQueryRequest{QueryType: queryType, Window: "1h"},
	})
}

func TestQueryTimeout_StopsSlowQueries(t *testing.T) {
	blocking := &fakeCostModel{
		allocations: func(ctx context.Context) (*opencost.AllocationSetRange, error) {
			return nil, waitUntilDone(ctx)
		},
	}
	tests := []struct {
		queryType QueryType
		server    *MCPServer
	}{
		{AllocationQueryType, &MCPServer{costModel: blocking}},
		{EfficiencyQueryType, &MCPServer{costModel: blocking}},
		{CloudCostQueryType, &MCPServer{cloudQuerier: &blockingQuerier{}}},
	}

	for _, tt := range tests {
		t.Run(string(tt.queryType), func(t *testing.T) {
			t.Setenv(env.MCPQueryTimeoutSecondsEnvVar, "1")

			started := time.Now()
			resp, err := process(context.Background(), tt.server, tt.queryType)
			elapsed := time.Since(started)

			require.Error(t, err)
			assert.Nil(t, resp)
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Contains(t, err.Error(), "MCP_QUERY_TIMEOUT_SECONDS")
			assert.GreaterOrEqual(t, elapsed, time.Second)
			assert.Less(t, elapsed, 10*time.Second)
		})
	}
}

func TestQueryTimeout_FastQueriesUnchanged(t *testing.T) {
	t.Setenv(env.MCPQueryTimeoutSecondsEnvVar, "1")
	s := &MCPServer{costModel: &fakeCostModel{
		allocations: func(context.Context) (*opencost.AllocationSetRange, error) { return sampleAllocations(), nil },
		assets:      func() (*opencost.AssetSet, error) { return sampleAssets(), nil },
	}}

	t.Run("allocation", func(t *testing.T) {
		resp, err := process(context.Background(), s, AllocationQueryType)
		require.NoError(t, err)
		assert.Equal(t, transformAllocationSetRange(sampleAllocations()), resp.Data)
	})

	t.Run("efficiency", func(t *testing.T) {
		resp, err := process(context.Background(), s, EfficiencyQueryType)
		require.NoError(t, err)
		data, ok := resp.Data.(*EfficiencyResponse)
		require.True(t, ok)
		require.Len(t, data.Efficiencies, 1)
		want := computeEfficiencyMetric(sampleAllocations().Allocations[0].Allocations["pod-a"], efficiencyBufferMultiplier)
		assert.Equal(t, want, data.Efficiencies[0])
	})

	t.Run("asset", func(t *testing.T) {
		resp, err := process(context.Background(), s, AssetQueryType)
		require.NoError(t, err)
		assert.Equal(t, transformAssetSet(sampleAssets()), resp.Data)
	})
}

// Work that cannot be interrupted, a step in progress or an asset computation, runs to the end. Its result is returned
// even when it is ready only after the limit.
func TestQueryTimeout_LateResultIsReturned(t *testing.T) {
	s := &MCPServer{costModel: &fakeCostModel{
		allocations: func(ctx context.Context) (*opencost.AllocationSetRange, error) {
			if err := waitUntilDone(ctx); !errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			return sampleAllocations(), nil
		},
		assets: func() (*opencost.AssetSet, error) {
			// There is no context to wait on here, so outlast the limit.
			time.Sleep(1500 * time.Millisecond)
			return sampleAssets(), nil
		},
	}}

	for _, queryType := range []QueryType{AllocationQueryType, EfficiencyQueryType, AssetQueryType} {
		t.Run(string(queryType), func(t *testing.T) {
			t.Setenv(env.MCPQueryTimeoutSecondsEnvVar, "1")

			resp, err := process(context.Background(), s, queryType)

			require.NoError(t, err)
			require.NotNil(t, resp)
			switch data := resp.Data.(type) {
			case *AllocationResponse:
				assert.Len(t, data.Allocations["allocations"].Allocations, 1)
			case *EfficiencyResponse:
				assert.Len(t, data.Efficiencies, 1)
			case *AssetResponse:
				assert.Equal(t, transformAssetSet(sampleAssets()), data)
			default:
				t.Fatalf("unexpected data type %T", data)
			}
		})
	}
}

func TestQueryTimeout_UnrelatedErrorIsNotReported(t *testing.T) {
	t.Setenv(env.MCPQueryTimeoutSecondsEnvVar, "1")
	queryErr := errors.New("prometheus is unreachable")
	s := &MCPServer{costModel: &fakeCostModel{
		allocations: func(ctx context.Context) (*opencost.AllocationSetRange, error) {
			if err := waitUntilDone(ctx); !errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			return nil, queryErr
		},
	}}

	resp, err := process(context.Background(), s, AllocationQueryType)

	require.Error(t, err)
	assert.Nil(t, resp)
	assert.ErrorIs(t, err, queryErr)
	assert.NotContains(t, err.Error(), "MCP_QUERY_TIMEOUT_SECONDS")
}

func TestQueryTimeout_CallerCancellationIsNotReported(t *testing.T) {
	// endDuringQuery returns a server whose cost model calls endCaller, which ends the caller's context, while it is
	// being queried, then either reports the context error or returns a result.
	endDuringQuery := func(endCaller func(), succeed bool) *MCPServer {
		return &MCPServer{costModel: &fakeCostModel{
			allocations: func(ctx context.Context) (*opencost.AllocationSetRange, error) {
				endCaller()
				if succeed {
					return sampleAllocations(), nil
				}
				return nil, waitUntilDone(ctx)
			},
			assets: func() (*opencost.AssetSet, error) {
				endCaller()
				return sampleAssets(), nil
			},
		}}
	}

	for _, queryType := range []QueryType{AllocationQueryType, EfficiencyQueryType, AssetQueryType} {
		for name, succeed := range map[string]bool{"query stopped": false, "query finished": true} {
			t.Run(string(queryType)+"/canceled, "+name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				_, err := process(ctx, endDuringQuery(cancel, succeed), queryType)

				require.Error(t, err)
				assert.ErrorIs(t, err, context.Canceled)
				assert.NotContains(t, err.Error(), "MCP_QUERY_TIMEOUT_SECONDS")
			})
		}

		t.Run(string(queryType)+"/deadline passed, query finished", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			queried := false
			outlastDeadline := func() {
				queried = true
				<-ctx.Done()
			}

			_, err := process(ctx, endDuringQuery(outlastDeadline, true), queryType)

			require.True(t, queried, "the deadline passed before the query started")
			require.Error(t, err)
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.NotContains(t, err.Error(), "MCP_QUERY_TIMEOUT_SECONDS")
		})
	}

	t.Run("caller deadline shorter than the limit", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		s := &MCPServer{costModel: &fakeCostModel{
			allocations: func(ctx context.Context) (*opencost.AllocationSetRange, error) {
				return nil, waitUntilDone(ctx)
			},
		}}

		_, err := process(ctx, s, AllocationQueryType)

		require.Error(t, err)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.NotContains(t, err.Error(), "MCP_QUERY_TIMEOUT_SECONDS")
	})
}
