package costmodel

import (
	"bytes"
	"context"
	"encoding/csv"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/pkg/filemanager"
)

//go:generate moq -out moq_cloud_storage_test.go . CloudStorage:CloudStorageMock
//go:generate moq -out moq_allocation_model_test.go . AllocationModel:AllocationModelMock

func Test_UpdateCSV(t *testing.T) {
	t.Run("previous data doesn't exist, upload new data", func(t *testing.T) {
		storage := &filemanager.InMemoryFile{}
		model := &AllocationModelMock{
			DateRangeFunc: func(_ int) (time.Time, time.Time, error) {
				return time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2021, 1, 2, 0, 0, 0, 0, time.UTC), nil
			},
			ComputeAllocationFunc: func(start time.Time, end time.Time) (*opencost.AllocationSet, error) {
				return &opencost.AllocationSet{
					Allocations: map[string]*opencost.Allocation{
						"test": {
							Start:                  time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC), // required for GPU metrics
							End:                    time.Date(2021, 1, 2, 0, 0, 0, 0, time.UTC),
							CPUCoreUsageAverage:    0.1,
							CPUCoreRequestAverage:  0.2,
							CPUCost:                0.3,
							RAMBytesUsageAverage:   0.4,
							RAMBytesRequestAverage: 0.5,
							RAMCost:                0.6,
							GPUHours:               48,
							GPUCost:                0.8,
							NetworkCost:            0.9,
							NetworkTransferBytes:   10,
							NetworkReceiveBytes:    11,
							PVs: map[opencost.PVKey]*opencost.PVAllocation{
								{
									Cluster: "test-cluster",
									Name:    "test-pv",
								}: {
									ByteHours: 48,
									Cost:      2.0,
								},
							}, // 2 PVBytes, 2 PVCost
							Properties: &opencost.AllocationProperties{
								Cluster:        "test-cluster",
								Namespace:      "test-namespace",
								Controller:     "test-controller-name",
								ControllerKind: "test-controller-kind",
								Pod:            "test-pod",
								Container:      "test-container",
							},
						},
					},
				}, nil
			},
		}
		err := UpdateCSV(context.TODO(), storage, model, false, nil)
		require.NoError(t, err)
		// uploaded a single file with the data
		assert.Len(t, model.ComputeAllocationCalls(), 1)
		assert.Equal(t, time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC), model.ComputeAllocationCalls()[0].Start)
		assert.Equal(t, time.Date(2021, 1, 2, 0, 0, 0, 0, time.UTC), model.ComputeAllocationCalls()[0].End)
		assert.Equal(t, `Date,Namespace,Cluster,ControllerKind,ControllerName,Pod,Container,CPUCoreUsageAverage,CPUCoreRequestAverage,RAMBytesUsageAverage,RAMBytesRequestAverage,NetworkReceiveBytes,NetworkTransferBytes,GPUs,PVBytes,CPUCost,RAMCost,NetworkCost,PVCost,GPUCost,TotalCost
2021-01-01,test-namespace,test-cluster,test-controller-kind,test-controller-name,test-pod,test-container,0.1,0.2,0.4,0.5,11,10,2,2,0.3,0.6,0.9,2,0.8,4.6000000000000005
`, string(storage.Data))
	})

	t.Run("export labels", func(t *testing.T) {
		storage := &filemanager.InMemoryFile{}
		model := &AllocationModelMock{
			DateRangeFunc: func(_ int) (time.Time, time.Time, error) {
				return time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2021, 1, 2, 0, 0, 0, 0, time.UTC), nil
			},
			ComputeAllocationFunc: func(start time.Time, end time.Time) (*opencost.AllocationSet, error) {
				return &opencost.AllocationSet{
					Allocations: map[string]*opencost.Allocation{
						"test": {
							Properties: &opencost.AllocationProperties{
								Namespace:      "test-namespace",
								Controller:     "test-controller-name",
								ControllerKind: "test-controller-kind",
								Pod:            "test-pod",
								Container:      "test-container",
								Labels: map[string]string{
									"test-label1": "test-value1",
									"test-label2": "test-value2",
								},
							},
						},
					},
				}, nil
			},
		}
		err := UpdateCSV(context.TODO(), storage, model, true, []string{"test-label1", "test-label2"})
		require.NoError(t, err)
		// uploaded a single file with the data
		assert.Len(t, model.ComputeAllocationCalls(), 1)
		assert.Equal(t, `Date,Namespace,Cluster,ControllerKind,ControllerName,Pod,Container,CPUCoreUsageAverage,CPUCoreRequestAverage,RAMBytesUsageAverage,RAMBytesRequestAverage,NetworkReceiveBytes,NetworkTransferBytes,GPUs,PVBytes,CPUCost,RAMCost,NetworkCost,PVCost,GPUCost,TotalCost,Labels,Label_test-label1,Label_test-label2
2021-01-01,test-namespace,,test-controller-kind,test-controller-name,test-pod,test-container,0,0,0,0,0,0,0,0,0,0,0,0,0,0,"{""test-label1"":""test-value1"",""test-label2"":""test-value2""}",test-value1,test-value2
`, string(storage.Data))
	})

	t.Run("merge new data with previous data (with different CSV structure)", func(t *testing.T) {
		storage := &filemanager.InMemoryFile{
			Data: []byte(`Date,Namespace,CPUCoreUsageAverage,CPUCoreRequestAverage,CPUCost,RAMBytesUsageAverage,RAMBytesRequestAverage,RAMCost,Label_app
2021-01-01,test-namespace,0.1,0.2,0.3,0.4,0.5,0.6,app1
`),
		}
		model := &AllocationModelMock{
			DateRangeFunc: func(_ int) (time.Time, time.Time, error) {
				return time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2021, 1, 3, 0, 0, 0, 0, time.UTC), nil
			},
			ComputeAllocationFunc: func(start time.Time, end time.Time) (*opencost.AllocationSet, error) {
				return &opencost.AllocationSet{
					Allocations: map[string]*opencost.Allocation{
						"test": {
							Properties: &opencost.AllocationProperties{
								Namespace: "test-namespace",
							},
							CPUCost: 1,
						},
					},
				}, nil
			},
		}
		err := UpdateCSV(context.TODO(), storage, model, false, nil)
		require.NoError(t, err)
		// uploaded a single file with the data
		assert.Len(t, model.ComputeAllocationCalls(), 1)
		assert.Len(t, model.ComputeAllocationCalls(), 1)
		// 2021-01-01 is already in the export file, so we only compute for 2021-01-02
		assert.Equal(t, time.Date(2021, 1, 2, 0, 0, 0, 0, time.UTC), model.ComputeAllocationCalls()[0].Start)
		assert.Equal(t, time.Date(2021, 1, 3, 0, 0, 0, 0, time.UTC), model.ComputeAllocationCalls()[0].End)
		assert.Equal(t, `Date,Namespace,CPUCoreUsageAverage,CPUCoreRequestAverage,CPUCost,RAMBytesUsageAverage,RAMBytesRequestAverage,RAMCost,Label_app,Cluster,ControllerKind,ControllerName,Pod,Container,NetworkReceiveBytes,NetworkTransferBytes,GPUs,PVBytes,NetworkCost,PVCost,GPUCost,TotalCost
2021-01-01,test-namespace,0.1,0.2,0.3,0.4,0.5,0.6,app1,,,,,,,,,,,,,
2021-01-02,test-namespace,0,0,1,0,0,0,,,,,,,0,0,0,0,0,0,0,1
`, string(storage.Data))
	})

	t.Run("data already present in export file, export should be skipped", func(t *testing.T) {
		data := `Date,Name,CPUCoreUsageAverage,CPUCoreRequestAverage,CPUCost,RAMBytesUsageAverage,RAMBytesRequestAverage,RAMCost
2021-01-01,test,0.1,0.2,0.3,0.4,0.5,0.6
`
		storage := &filemanager.InMemoryFile{
			Data: []byte(data),
		}
		model := &AllocationModelMock{
			DateRangeFunc: func(_ int) (time.Time, time.Time, error) {
				return time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2021, 1, 2, 0, 0, 0, 0, time.UTC), nil
			},
		}
		err := UpdateCSV(context.TODO(), storage, model, false, nil)
		require.Equal(t, err, errNoData)
		assert.Equal(t, string(storage.Data), data)
		assert.Len(t, model.ComputeAllocationCalls(), 0)
	})

	t.Run("allocation data is empty", func(t *testing.T) {
		model := &AllocationModelMock{
			ComputeAllocationFunc: func(start time.Time, end time.Time) (*opencost.AllocationSet, error) {
				return &opencost.AllocationSet{
					Allocations: nil,
				}, nil
			},
			DateRangeFunc: func(_ int) (time.Time, time.Time, error) {
				return time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2021, 1, 3, 0, 0, 0, 0, time.UTC), nil
			},
		}
		storage := &filemanager.InMemoryFile{}
		err := UpdateCSV(context.TODO(), storage, model, false, nil)
		require.Equal(t, err, errNoData)
	})
}

func TestUpdateCSVWritesIdleRows(t *testing.T) {
	start := time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 0, 1)
	idle := &opencost.Allocation{
		Name:       "cluster/__idle__",
		Properties: &opencost.AllocationProperties{Cluster: "cluster"},
		Start:      start,
		End:        end,
		Window:     opencost.NewClosedWindow(start, end),
		GPUCost:    4,
	}
	base := &AllocationModelMock{
		DateRangeFunc: func(int) (time.Time, time.Time, error) { return start, end, nil },
	}
	model := &csvIdleAllocationModel{
		AllocationModel: base,
		compute: func(from, to time.Time) (*opencost.AllocationSetRange, error) {
			require.Equal(t, start, from)
			require.Equal(t, end, to)
			return opencost.NewAllocationSetRange(opencost.NewAllocationSet(start, end, idle)), nil
		},
	}
	storage := &filemanager.InMemoryFile{}
	require.NoError(t, UpdateCSV(t.Context(), storage, model, false, nil))
	rows, err := csv.NewReader(bytes.NewReader(storage.Data)).ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 2)
	row := make(map[string]string, len(rows[0]))
	for i, column := range rows[0] {
		row[column] = rows[1][i]
	}
	assert.Equal(t, "cluster", row["Cluster"])
	assert.Equal(t, "__idle__", row["Container"])
	assert.Equal(t, "4", row["GPUCost"])
	assert.Equal(t, "4", row["TotalCost"])
}

func TestUpdateCSVIdleModesUseAllocationAggregation(t *testing.T) {
	start := time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 0, 1)
	window := opencost.NewClosedWindow(start, end)

	newInputs := func() (*opencost.AllocationSet, *opencost.AssetSet) {
		allocations := opencost.NewAllocationSet(start, end,
			&opencost.Allocation{
				Name:       "cluster-a/ns/pod-1/container",
				Window:     window,
				Start:      start,
				End:        end,
				CPUCost:    10,
				Properties: &opencost.AllocationProperties{Cluster: "cluster-a", Node: "node-a", Namespace: "ns", Pod: "pod-1", Container: "container"},
			},
			&opencost.Allocation{
				Name:       "cluster-a/ns/pod-2/container",
				Window:     window,
				Start:      start,
				End:        end,
				CPUCost:    30,
				Properties: &opencost.AllocationProperties{Cluster: "cluster-a", Node: "node-a", Namespace: "ns", Pod: "pod-2", Container: "container"},
			},
		)

		nodeA := opencost.NewNode("node-a", "cluster-a", "", start, end, window)
		nodeA.CPUCost = 60 // $40 workload + $20 idle
		nodeA.GPUCost = 8  // No workload uses GPU, so this remains idle.
		nodeB := opencost.NewNode("node-b", "cluster-b", "", start, end, window)
		nodeB.CPUCost = 40 // Cluster B has no workloads; all cost remains idle.
		assets := opencost.NewAssetSet(start, end, nodeA, nodeB)
		return allocations, assets
	}

	for _, mode := range []string{"exclude", "separate", "share"} {
		t.Run(mode, func(t *testing.T) {
			allocations, assets := newInputs()
			base := &AllocationModelMock{
				DateRangeFunc: func(int) (time.Time, time.Time, error) { return start, end, nil },
				ComputeAllocationFunc: func(time.Time, time.Time) (*opencost.AllocationSet, error) {
					return allocations.Clone(), nil
				},
			}

			var model AllocationModel = base
			if mode != "exclude" {
				shareIdle := mode == "share"
				model = &csvIdleAllocationModel{
					AllocationModel: base,
					compute: func(time.Time, time.Time) (*opencost.AllocationSetRange, error) {
						set := allocations.Clone()
						idle, err := computeIdleAllocations(set, assets, false)
						if err != nil {
							return nil, err
						}
						for _, allocation := range idle.Allocations {
							if err := set.Insert(allocation); err != nil {
								return nil, err
							}
						}
						aggregate, err := ParseAggregationProperties(nil)
						if err != nil {
							return nil, err
						}
						shareMode := opencost.ShareNone
						if shareIdle {
							shareMode = opencost.ShareWeighted
						}
						if err := set.AggregateBy(aggregate, &opencost.AllocationAggregationOptions{ShareIdle: shareMode, SplitIdle: true}); err != nil {
							return nil, err
						}
						return opencost.NewAllocationSetRange(set), nil
					},
				}
			}

			storage := &filemanager.InMemoryFile{}
			require.NoError(t, UpdateCSV(t.Context(), storage, model, false, nil))
			rows, err := csv.NewReader(bytes.NewReader(storage.Data)).ReadAll()
			require.NoError(t, err)
			type exportedCosts struct {
				cpu, gpu, total float64
			}
			got := map[string]exportedCosts{}
			var total float64
			for _, row := range rows[1:] {
				values := make(map[string]string, len(rows[0]))
				for i, column := range rows[0] {
					values[column] = row[i]
				}
				cpuCost, parseErr := strconv.ParseFloat(values["CPUCost"], 64)
				require.NoError(t, parseErr)
				gpuCost, parseErr := strconv.ParseFloat(values["GPUCost"], 64)
				require.NoError(t, parseErr)
				allocationCost, parseErr := strconv.ParseFloat(values["TotalCost"], 64)
				require.NoError(t, parseErr)
				total += allocationCost
				key := values["Cluster"] + "/" + values["Pod"] + "/" + values["Container"]
				got[key] = exportedCosts{cpu: cpuCost, gpu: gpuCost, total: allocationCost}
			}

			switch mode {
			case "exclude":
				assert.InDelta(t, 40, total, 1e-9)
				assert.Equal(t, 10.0, got["cluster-a/pod-1/container"].cpu)
				assert.Equal(t, 30.0, got["cluster-a/pod-2/container"].cpu)
			case "separate":
				assert.InDelta(t, 108, total, 1e-9)
				assert.Equal(t, 10.0, got["cluster-a/pod-1/container"].cpu)
				assert.Equal(t, 30.0, got["cluster-a/pod-2/container"].cpu)
				assert.Equal(t, 20.0, got["cluster-a//__idle__"].cpu)
				assert.Equal(t, 8.0, got["cluster-a//__idle__"].gpu)
				assert.Equal(t, 28.0, got["cluster-a//__idle__"].total)
				assert.Equal(t, 40.0, got["cluster-b//__idle__"].cpu)
			case "share":
				assert.InDelta(t, 108, total, 1e-9)
				assert.Equal(t, 15.0, got["cluster-a/pod-1/container"].cpu)
				assert.Equal(t, 45.0, got["cluster-a/pod-2/container"].cpu)
				assert.Equal(t, 0.0, got["cluster-a//__idle__"].cpu)
				assert.Equal(t, 8.0, got["cluster-a//__idle__"].gpu)
				assert.Equal(t, 8.0, got["cluster-a//__idle__"].total)
				assert.Equal(t, 40.0, got["cluster-b//__idle__"].cpu)
			}

			if mode != "exclude" {
				result, err := model.ComputeAllocation(start, end)
				require.NoError(t, err)
				assert.Len(t, result.IdleAllocations(), 2, "idle index should match retained idle rows")
			}
		})
	}
}

func TestCSVAllocationModelIdleMode(t *testing.T) {
	model := &CostModel{}
	excluded, err := model.CSVAllocationModel(t.Context(), "exclude")
	require.NoError(t, err)
	assert.Same(t, model, excluded)

	for _, mode := range []string{"separate", "share"} {
		selected, err := model.CSVAllocationModel(t.Context(), mode)
		require.NoError(t, err)
		assert.IsType(t, &csvIdleAllocationModel{}, selected)
	}
	_, err = model.CSVAllocationModel(t.Context(), "typo")
	require.Error(t, err)
}
