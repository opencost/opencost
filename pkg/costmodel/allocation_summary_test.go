package costmodel

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/stretchr/testify/assert"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/pkg/cloud/provider"
	"github.com/opencost/opencost/pkg/config"
)

func TestSummarizeAllocationSetRange_GPUEfficiency(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	start := time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	window := opencost.NewClosedWindow(start, end)

	alloc := func(name string, gpuCost float64, request, usage *float64) *opencost.Allocation {
		var gpu *opencost.GPUAllocation
		if request != nil || usage != nil {
			gpu = &opencost.GPUAllocation{GPURequestAverage: request, GPUUsageAverage: usage}
		}
		return &opencost.Allocation{
			Name: name,
			Properties: &opencost.AllocationProperties{
				Cluster:   "cluster",
				Namespace: "namespace",
				Pod:       "pod",
				Container: "container",
			},
			Start:         start,
			End:           end,
			GPUCost:       gpuCost,
			GPUAllocation: gpu,
		}
	}

	newRange := func(allocs ...*opencost.Allocation) *opencost.AllocationSetRange {
		asr := opencost.NewAllocationSetRange()
		asr.Append(opencost.NewAllocationSet(start, end, allocs...))
		return asr
	}

	cases := map[string]struct {
		asr  *opencost.AllocationSetRange
		want float64
	}{
		"busy 10 idle 90": {
			asr: newRange(
				alloc("cluster/namespace/pod/container/busy", 10, f(1), f(1)),
				alloc("cluster/namespace/pod/container/idle", 90, f(1), f(0)),
			),
			want: 0.10,
		},
		"busy 90 idle 10": {
			asr: newRange(
				alloc("cluster/namespace/pod/container/busy", 90, f(1), f(1)),
				alloc("cluster/namespace/pod/container/idle", 10, f(1), f(0)),
			),
			want: 0.90,
		},
		"unobserved excluded": {
			asr: newRange(
				alloc("cluster/namespace/pod/container/busy", 10, f(1), f(1)),
				alloc("cluster/namespace/pod/container/unobserved", 90, nil, nil),
			),
			want: 1.0,
		},
		"missing request excluded": {
			asr: newRange(
				alloc("cluster/namespace/pod/container/busy", 10, f(1), f(1)),
				alloc("cluster/namespace/pod/container/missing-request", 90, nil, f(0.5)),
			),
			want: 1.0,
		},
		"zero cost observed does not fall back": {
			asr: newRange(
				alloc("cluster/namespace/pod/container/zero", 0, f(1), f(0.5)),
				alloc("cluster/namespace/pod/container/unobserved", 100, nil, nil),
			),
			want: 0.0,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			sasr, err := summarizeAllocationSetRange(tc.asr, []string{"namespace"}, opencost.AccumulateOptionNone, window)
			if err != nil {
				t.Fatalf("summarizeAllocationSetRange: %s", err)
			}
			if len(sasr.SummaryAllocationSets) != 1 {
				t.Fatalf("expected 1 summary allocation set, got %d", len(sasr.SummaryAllocationSets))
			}
			sa, ok := sasr.SummaryAllocationSets[0].SummaryAllocations["namespace"]
			if !ok {
				t.Fatalf("expected summary allocation for namespace")
			}
			if got := sa.GPUEfficiency(); math.Abs(got-tc.want) > 1e-9 {
				t.Errorf("GPUEfficiency() = %f, want %f", got, tc.want)
			}

			bs, err := json.Marshal(sasr)
			if err != nil {
				t.Fatalf("json.Marshal: %s", err)
			}
			var body map[string]any
			if err := json.Unmarshal(bs, &body); err != nil {
				t.Fatalf("json.Unmarshal: %s", err)
			}
			sets, ok := body["sets"].([]any)
			if !ok || len(sets) != 1 {
				t.Fatalf("expected one set in JSON response, got %v", body["sets"])
			}
			set, ok := sets[0].(map[string]any)
			if !ok {
				t.Fatalf("expected set object in JSON response")
			}
			allocations, ok := set["allocations"].(map[string]any)
			if !ok {
				t.Fatalf("expected allocations object in JSON response")
			}
			ns, ok := allocations["namespace"].(map[string]any)
			if !ok {
				t.Fatalf("expected namespace allocation in JSON response")
			}
			if _, ok := ns["efficiency"]; !ok {
				t.Errorf("expected efficiency in JSON response")
			}
			if _, ok := ns["gpuEfficiency"]; !ok {
				t.Errorf("expected gpuEfficiency in JSON response")
			}
			if got := ns["gpuEfficiency"].(float64); math.Abs(got-tc.want) > 1e-9 {
				t.Errorf("JSON gpuEfficiency = %f, want %f", got, tc.want)
			}
		})
	}
}

func TestSummarizeAllocationSetRange_GPUEfficiency_Accumulate(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	start := time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC)
	mid := start.Add(time.Hour)
	end := mid.Add(time.Hour)
	window := opencost.NewClosedWindow(start, end)

	alloc := func(name string, gpuCost float64, request, usage *float64) *opencost.Allocation {
		return &opencost.Allocation{
			Name: name,
			Properties: &opencost.AllocationProperties{
				Cluster:   "cluster",
				Namespace: "namespace",
				Pod:       "pod",
				Container: "container",
			},
			Start:         start,
			End:           end,
			GPUCost:       gpuCost,
			GPUAllocation: &opencost.GPUAllocation{GPURequestAverage: request, GPUUsageAverage: usage},
		}
	}

	asr := opencost.NewAllocationSetRange()
	asr.Append(opencost.NewAllocationSet(start, mid, alloc("cluster/namespace/pod/container/busy", 10, f(1), f(1))))
	asr.Append(opencost.NewAllocationSet(mid, end, alloc("cluster/namespace/pod/container/idle", 90, f(1), f(0))))

	sasr, err := summarizeAllocationSetRange(asr, []string{"namespace"}, opencost.AccumulateOptionAll, window)
	if err != nil {
		t.Fatalf("summarizeAllocationSetRange: %s", err)
	}
	if len(sasr.SummaryAllocationSets) != 1 {
		t.Fatalf("expected 1 summary allocation set, got %d", len(sasr.SummaryAllocationSets))
	}
	sa, ok := sasr.SummaryAllocationSets[0].SummaryAllocations["namespace"]
	if !ok {
		t.Fatalf("expected summary allocation for namespace")
	}
	if got := sa.GPUEfficiency(); math.Abs(got-0.10) > 1e-9 {
		t.Errorf("GPUEfficiency() = %f, want 0.10", got)
	}
}

func TestComputeAllocationHandlerSummary_FilterMatchesNothing(t *testing.T) {
	dataSource := source.NewMockOpenCostDataSource()
	dataSource.ResolutionValue = time.Minute
	a := &Accesses{Model: &CostModel{
		DataSource:    dataSource,
		BatchDuration: 24 * time.Hour,
		Provider: &provider.CustomProvider{
			Config: provider.NewProviderConfig(config.NewConfigFileManager(nil), "default.json"),
		},
	}}

	for _, accumulate := range []string{"false", "true"} {
		t.Run("accumulate="+accumulate, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet,
				`/allocation/summary?window=1d&filter=namespace:%22none%22&accumulate=`+accumulate, nil)
			w := httptest.NewRecorder()

			a.ComputeAllocationHandlerSummary(w, r, httprouter.Params{})

			assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
		})
	}
}
