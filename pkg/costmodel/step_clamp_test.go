package costmodel

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/source"
	"github.com/opencost/opencost/pkg/cloud/models"
)

// stepTestProvider is a Provider with an empty but non-nil pricing config,
// which is all the step-window tests below need.
type stepTestProvider struct {
	mockProvider
}

func (p *stepTestProvider) GetConfig() (*models.CustomPricing, error) {
	return &models.CustomPricing{}, nil
}

func newStepTestCostModel() *CostModel {
	return &CostModel{
		DataSource:    source.NewMockOpenCostDataSource(),
		BatchDuration: time.Hour,
		Provider:      &stepTestProvider{},
	}
}

func stepTestWindow(t *testing.T) opencost.Window {
	t.Helper()
	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	return opencost.NewClosedWindow(start, start.Add(10*time.Hour))
}

// A step that does not divide the window must not query or cost time past the
// window end; the last sub-window is clamped to the end.
func TestQueryAllocation_ClampsLastStepToWindowEnd(t *testing.T) {
	window := stepTestWindow(t)

	tests := []struct {
		name  string
		step  time.Duration
		count int
	}{
		{name: "divides window", step: 5 * time.Hour, count: 2},
		{name: "does not divide window", step: 4 * time.Hour, count: 3},
		{name: "larger than window", step: 12 * time.Hour, count: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cm := newStepTestCostModel()
			asr, err := cm.QueryAllocation(window, tt.step, nil, false, false, false, false, false,
				opencost.AccumulateOptionNone, false, "")
			require.NoError(t, err)
			require.Len(t, asr.Allocations, tt.count)

			var covered time.Duration
			for _, as := range asr.Allocations {
				assert.False(t, as.Start().Before(*window.Start()), "set starts before the window: %s", opencost.NewClosedWindow(as.Start(), as.End()))
				assert.False(t, as.End().After(*window.End()), "set ends after the window: %s", opencost.NewClosedWindow(as.Start(), as.End()))
				covered += as.End().Sub(as.Start())
			}
			assert.Equal(t, window.Duration(), covered)
			assert.Equal(t, *window.End(), asr.Allocations[len(asr.Allocations)-1].End())
		})
	}
}

// The /allocation/summary handler steps the query itself, so it needs the same
// clamp.
func TestComputeAllocationHandlerSummary_ClampsLastStepToWindowEnd(t *testing.T) {
	window := stepTestWindow(t)
	a := &Accesses{Model: newStepTestCostModel()}

	u := "/allocation/summary?window=" +
		window.Start().Format(time.RFC3339) + "," + window.End().Format(time.RFC3339) +
		"&step=4h"
	r := httptest.NewRequest(http.MethodGet, u, nil)
	w := httptest.NewRecorder()
	a.ComputeAllocationHandlerSummary(w, r, httprouter.Params{})

	require.Equal(t, http.StatusOK, w.Code)

	var body struct {
		Code int `json:"code"`
		Data struct {
			Sets []struct {
				Window struct {
					Start time.Time `json:"start"`
					End   time.Time `json:"end"`
				} `json:"window"`
			} `json:"sets"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	require.Len(t, body.Data.Sets, 3)

	for _, s := range body.Data.Sets {
		assert.False(t, s.Window.End.After(*window.End()), "set ends after the window: %s - %s", s.Window.Start, s.Window.End)
	}
	assert.Equal(t, *window.End(), body.Data.Sets[len(body.Data.Sets)-1].Window.End)
}

// An accepted step can leave a subsecond final interval when clamped to the
// window end; it must still cover the window and reach the query layer as a
// non-empty duration.
func TestQueryAllocation_ClampsSubsecondRemainder(t *testing.T) {
	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	window := opencost.NewClosedWindow(start, start.Add(8*time.Hour))
	step := 4*time.Hour - 250*time.Millisecond

	cm := newStepTestCostModel()
	asr, err := cm.QueryAllocation(window, step, nil, false, false, false, false, false,
		opencost.AccumulateOptionNone, false, "")
	require.NoError(t, err)
	require.Len(t, asr.Allocations, 3)

	var covered time.Duration
	for _, as := range asr.Allocations {
		assert.False(t, as.Start().Before(*window.Start()), "set starts before the window: %s", opencost.NewClosedWindow(as.Start(), as.End()))
		assert.False(t, as.End().After(*window.End()), "set ends after the window: %s", opencost.NewClosedWindow(as.Start(), as.End()))
		covered += as.End().Sub(as.Start())
	}
	assert.Equal(t, window.Duration(), covered)
	last := asr.Allocations[len(asr.Allocations)-1]
	assert.Equal(t, 500*time.Millisecond, last.End().Sub(last.Start()))
	assert.Equal(t, *window.End(), last.End())
}

// The /allocation/summary handler steps the query itself, so a clamped
// subsecond remainder must work there as well.
func TestComputeAllocationHandlerSummary_ClampsSubsecondRemainder(t *testing.T) {
	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	window := opencost.NewClosedWindow(start, start.Add(8*time.Hour))
	a := &Accesses{Model: newStepTestCostModel()}

	u := "/allocation/summary?window=" +
		window.Start().Format(time.RFC3339) + "," + window.End().Format(time.RFC3339) +
		"&step=3h59m59.75s"
	r := httptest.NewRequest(http.MethodGet, u, nil)
	w := httptest.NewRecorder()
	a.ComputeAllocationHandlerSummary(w, r, httprouter.Params{})

	require.Equal(t, http.StatusOK, w.Code)

	var body struct {
		Code int `json:"code"`
		Data struct {
			Sets []struct {
				Window struct {
					Start time.Time `json:"start"`
					End   time.Time `json:"end"`
				} `json:"window"`
			} `json:"sets"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	require.Len(t, body.Data.Sets, 3)

	for _, s := range body.Data.Sets {
		assert.False(t, s.Window.End.After(*window.End()), "set ends after the window: %s - %s", s.Window.Start, s.Window.End)
	}
	last := body.Data.Sets[len(body.Data.Sets)-1]
	assert.Equal(t, *window.End(), last.Window.End)
	assert.True(t, last.Window.Start.Before(*window.End()), "last set is empty: %s - %s", last.Window.Start, last.Window.End)
}
