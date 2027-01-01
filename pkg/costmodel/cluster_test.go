package costmodel

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func Test_filterOutLocalPVs(t *testing.T) {
	testCases := []struct {
		name     string
		input    map[DiskIdentifier]*Disk
		expected map[DiskIdentifier]*Disk
	}{
		{
			name: "Filter out local PVs",
			input: map[DiskIdentifier]*Disk{
				{Cluster: "cluster1", Name: "pv1"}:              {Name: "pv1"},
				{Cluster: "cluster1", Name: "local-pv-123"}:     {Name: "local-pv-123"},
				{Cluster: "cluster2", Name: "pv2"}:              {Name: "pv2"},
				{Cluster: "cluster2", Name: "local-pv-456"}:     {Name: "local-pv-456"},
				{Cluster: "cluster3", Name: "not-local-pv-789"}: {Name: "not-local-pv-789"},
			},
			expected: map[DiskIdentifier]*Disk{
				{Cluster: "cluster1", Name: "pv1"}:              {Name: "pv1"},
				{Cluster: "cluster2", Name: "pv2"}:              {Name: "pv2"},
				{Cluster: "cluster3", Name: "not-local-pv-789"}: {Name: "not-local-pv-789"},
			},
		},
		{
			name: "No local PVs to filter",
			input: map[DiskIdentifier]*Disk{
				{Cluster: "cluster1", Name: "pv1"}: {Name: "pv1"},
				{Cluster: "cluster2", Name: "pv2"}: {Name: "pv2"},
			},
			expected: map[DiskIdentifier]*Disk{
				{Cluster: "cluster1", Name: "pv1"}: {Name: "pv1"},
				{Cluster: "cluster2", Name: "pv2"}: {Name: "pv2"},
			},
		},
		{
			name:     "Empty input",
			input:    map[DiskIdentifier]*Disk{},
			expected: map[DiskIdentifier]*Disk{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := filterOutLocalPVs(tc.input)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestCostTimesMinuteAndCount(t *testing.T) {
	withID := NodeIdentifier{Cluster: "c", Name: "n", ProviderID: "id"}
	noID := NodeIdentifier{Cluster: "c", Name: "n"}
	shortLived := NodeIdentifier{Cluster: "c", Name: "short", ProviderID: "short-id"}
	noCount := NodeIdentifier{Cluster: "c", Name: "nocount", ProviderID: "nc-id"}
	zeroMin := NodeIdentifier{Cluster: "c", Name: "zero", ProviderID: "z-id"}
	activeOnly := NodeIdentifier{Cluster: "c", Name: "active-only", ProviderID: "a-id"}

	activeDataMap := map[NodeIdentifier]activeData{
		withID:     {minutes: 60},
		noCount:    {minutes: 30},
		zeroMin:    {minutes: 0},
		activeOnly: {minutes: 60},
	}
	resourceCountMap := map[nodeIdentifierNoProviderID]float64{
		{Cluster: "c", Name: "n"}:     8,
		{Cluster: "c", Name: "short"}: 4,
		{Cluster: "c", Name: "zero"}:  8,
	}
	costMap := map[NodeIdentifier]float64{
		withID:     0.03,
		noID:       0.03,
		shortLived: 0.05,
		noCount:    0.06,
		zeroMin:    0.03,
	}

	costTimesMinuteAndCount(activeDataMap, costMap, resourceCountMap)

	assert.InDelta(t, 0.24, costMap[withID], 1e-9)
	assert.InDelta(t, 0.03, costMap[noCount], 1e-9)
	assert.Equal(t, 0.0, costMap[zeroMin])
	assert.Equal(t, 0.0, costMap[noID])
	assert.Equal(t, 0.0, costMap[shortLived])
	_, exists := costMap[activeOnly]
	assert.False(t, exists)
}

func TestCostTimesMinute(t *testing.T) {
	withID := NodeIdentifier{Cluster: "c", Name: "n", ProviderID: "id"}
	halfHour := NodeIdentifier{Cluster: "c", Name: "half", ProviderID: "h-id"}
	noID := NodeIdentifier{Cluster: "c", Name: "n"}
	shortLived := NodeIdentifier{Cluster: "c", Name: "short", ProviderID: "short-id"}
	zeroMin := NodeIdentifier{Cluster: "c", Name: "zero", ProviderID: "z-id"}
	activeOnly := NodeIdentifier{Cluster: "c", Name: "active-only", ProviderID: "a-id"}

	activeDataMap := map[NodeIdentifier]activeData{
		withID:     {minutes: 60},
		halfHour:   {minutes: 30},
		zeroMin:    {minutes: 0},
		activeOnly: {minutes: 60},
	}
	costMap := map[NodeIdentifier]float64{
		withID:     24.0,
		halfHour:   24.0,
		noID:       24.0,
		shortLived: 12.0,
		zeroMin:    24.0,
	}

	costTimesMinute(activeDataMap, costMap)

	assert.InDelta(t, 24.0, costMap[withID], 1e-9)
	assert.InDelta(t, 12.0, costMap[halfHour], 1e-9)
	assert.Equal(t, 0.0, costMap[zeroMin])
	assert.Equal(t, 0.0, costMap[noID])
	assert.Equal(t, 0.0, costMap[shortLived])
	_, exists := costMap[activeOnly]
	assert.False(t, exists)
}
