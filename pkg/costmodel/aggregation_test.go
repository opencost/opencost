package costmodel

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
	sysenv "github.com/opencost/opencost/core/pkg/env"
	"github.com/opencost/opencost/core/pkg/opencost"
	"github.com/opencost/opencost/core/pkg/util/httputil"
	"github.com/opencost/opencost/pkg/util/httpserver"
)

func TestParseAggregationProperties_Default(t *testing.T) {
	got, err := ParseAggregationProperties([]string{})
	expected := []string{
		opencost.AllocationClusterProp,
		opencost.AllocationNodeProp,
		opencost.AllocationNamespaceProp,
		opencost.AllocationPodProp,
		opencost.AllocationContainerProp,
	}

	if err != nil {
		t.Fatalf("TestParseAggregationPropertiesDefault: unexpected error: %s", err)
	}

	if len(expected) != len(got) {
		t.Fatalf("TestParseAggregationPropertiesDefault: expected length of %d, got: %d", len(expected), len(got))
	}

	for i := range got {
		if got[i] != expected[i] {
			t.Fatalf("TestParseAggregationPropertiesDefault: expected[i] should be %s, got[i]:%s", expected[i], got[i])
		}
	}
}

func TestParseAggregationProperties_All(t *testing.T) {
	got, err := ParseAggregationProperties([]string{"all"})

	if err != nil {
		t.Fatalf("TestParseAggregationPropertiesDefault: unexpected error: %s", err)
	}

	if len(got) != 0 {
		t.Fatalf("TestParseAggregationPropertiesDefault: expected length of 0, got: %d", len(got))
	}
}


func TestParseAggregationProperties_Filters(t *testing.T){
	input := []string{
		"  namespace  ",      // leading & trailing spaces
		"  label:app  ",      // label with spaces
		"annotation:owner  ",   // annotation
		"",                   // empty string
		"     ",              // string with only spaces
		"label:custom-label", //Custom label for testing..
		"annotation:custom-annotation", //Custom label for testing..
	}


	//Should be the parsed result..
	expected := []string{
		"namespace",
		"label:app",
		"annotation:owner",
		"label:custom_label",
		"annotation:custom_annotation",
	}

	//Feeding 'input' slice to the function to see what it returns..
	got,err:= ParseAggregationProperties(input)

	//If the function throws error , it fails the test..
	if err != nil{
		t.Fatalf("Unexpected Error : %v",err)
	}

	//Checking if the result and expected result have the same lengths in the slice..
	if len(got) != len(expected) {
		t.Fatalf("expected %d items, but got %d (items: %v)", len(expected), len(got), got)
	}


	//Now checking for each element to be the same , if not , test FAILS..
	for i:= range expected{
		if got[i] != expected[i]{
			t.Errorf("at index %d: expected %q, got %q", i, expected[i], got[i])
		}
	}



}




func TestResolveAccumulateOption(t *testing.T) {
	tests := []struct {
		name       string
		accumulate opencost.AccumulateOption
		input      string
		expected   opencost.AccumulateOption
		expectErr  bool
	}{
		{
			name:       "accumulate false without accumulateBy",
			accumulate: opencost.AccumulateOptionNone,
			input:      "",
			expected:   opencost.AccumulateOptionNone,
		},
		{
			name:       "accumulate true without accumulateBy defaults to all",
			accumulate: opencost.AccumulateOptionAll,
			input:      "",
			expected:   opencost.AccumulateOptionAll,
		},
		{
			name:       "accumulate day is preserved",
			accumulate: opencost.AccumulateOptionDay,
			input:      "",
			expected:   opencost.AccumulateOptionDay,
		},
		{
			name:       "accumulate week is preserved",
			accumulate: opencost.AccumulateOptionWeek,
			input:      "",
			expected:   opencost.AccumulateOptionWeek,
		},
		{
			name:       "accumulateBy overrides accumulate",
			accumulate: opencost.AccumulateOptionDay,
			input:      string(opencost.AccumulateOptionWeek),
			expected:   opencost.AccumulateOptionWeek,
		},
		{
			name:       "accumulate none with explicit accumulateBy",
			accumulate: opencost.AccumulateOptionNone,
			input:      string(opencost.AccumulateOptionHour),
			expected:   opencost.AccumulateOptionHour,
		},
		{
			name:       "accumulateBy none is valid",
			accumulate: opencost.AccumulateOptionWeek,
			input:      "none",
			expected:   opencost.AccumulateOptionNone,
		},
		{
			name:       "accumulateBy all is valid",
			accumulate: opencost.AccumulateOptionNone,
			input:      "all",
			expected:   opencost.AccumulateOptionAll,
		},
		{
			name:       "accumulateBy normalizes case",
			accumulate: opencost.AccumulateOptionNone,
			input:      "Week",
			expected:   opencost.AccumulateOptionWeek,
		},
		{
			name:       "accumulateBy quarter is valid",
			accumulate: opencost.AccumulateOptionNone,
			input:      string(opencost.AccumulateOptionQuarter),
			expected:   opencost.AccumulateOptionQuarter,
		},
		{
			name:       "accumulate quarter is preserved",
			accumulate: opencost.AccumulateOptionQuarter,
			input:      "",
			expected:   opencost.AccumulateOptionQuarter,
		},
		{
			name:       "invalid accumulateBy is flagged",
			accumulate: opencost.AccumulateOptionNone,
			input:      "nonsense",
			expected:   opencost.AccumulateOptionNone,
			expectErr:  true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveAccumulateOption(tc.accumulate, tc.input)
			if tc.expectErr && err == nil {
				t.Fatalf("expected error but got nil")
			}
			if !tc.expectErr && err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			if got != tc.expected {
				t.Fatalf("expected %q, got %q", tc.expected, got)
			}
		})
	}
}

func TestResolveAccumulateFromQuery_BackwardCompatibleTruthyValues(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{name: "true supported", input: "true"},
		{name: "all supported", input: "all"},
		{name: "1 supported", input: "1"},
		{name: "t supported", input: "t"},
		{name: "TRUE supported", input: "TRUE"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			values := url.Values{}
			values.Set("accumulate", tc.input)
			qp := httputil.NewQueryParams(values)
			got := resolveAccumulateFromQuery(qp)
			if got != opencost.AccumulateOptionAll {
				t.Fatalf("expected %q for %q, got %q", opencost.AccumulateOptionAll, tc.input, got)
			}
		})
	}
}

func TestResolveStepForAccumulate(t *testing.T) {
	tests := []struct {
		name         string
		step         time.Duration
		accumulateBy opencost.AccumulateOption
		expected     time.Duration
	}{
		{
			name:         "none keeps requested step",
			step:         14 * 24 * time.Hour,
			accumulateBy: opencost.AccumulateOptionNone,
			expected:     14 * 24 * time.Hour,
		},
		{
			name:         "day uses hourly step",
			step:         14 * 24 * time.Hour,
			accumulateBy: opencost.AccumulateOptionDay,
			expected:     time.Hour,
		},
		{
			name:         "day keeps daily step",
			step:         24 * time.Hour,
			accumulateBy: opencost.AccumulateOptionDay,
			expected:     24 * time.Hour,
		},
		{
			name:         "week uses daily step",
			step:         14 * 24 * time.Hour,
			accumulateBy: opencost.AccumulateOptionWeek,
			expected:     24 * time.Hour,
		},
		{
			name:         "week keeps weekly step",
			step:         7 * 24 * time.Hour,
			accumulateBy: opencost.AccumulateOptionWeek,
			expected:     7 * 24 * time.Hour,
		},
		{
			name:         "quarter uses daily step",
			step:         7 * 24 * time.Hour,
			accumulateBy: opencost.AccumulateOptionQuarter,
			expected:     24 * time.Hour,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveStepForAccumulate(tc.step, tc.accumulateBy)
			if got != tc.expected {
				t.Fatalf("expected %v, got %v", tc.expected, got)
			}
		})
	}
}

func TestResolveDefaultStepFromAccumulate(t *testing.T) {
	window := opencost.NewClosedWindow(
		time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC),
	)

	tests := []struct {
		name         string
		accumulateBy opencost.AccumulateOption
		expected     time.Duration
	}{
		{
			name:         "none defaults to window duration",
			accumulateBy: opencost.AccumulateOptionNone,
			expected:     window.Duration(),
		},
		{
			name:         "day defaults to daily",
			accumulateBy: opencost.AccumulateOptionDay,
			expected:     24 * time.Hour,
		},
		{
			name:         "week defaults to weekly",
			accumulateBy: opencost.AccumulateOptionWeek,
			expected:     7 * 24 * time.Hour,
		},
		{
			name:         "month defaults to daily",
			accumulateBy: opencost.AccumulateOptionMonth,
			expected:     24 * time.Hour,
		},
		{
			name:         "all defaults to window duration",
			accumulateBy: opencost.AccumulateOptionAll,
			expected:     window.Duration(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveDefaultStepFromAccumulate(window, tc.accumulateBy)
			if got != tc.expected {
				t.Fatalf("expected %v, got %v", tc.expected, got)
			}
		})
	}
}

func TestResolveStepFromQuery(t *testing.T) {
	window := opencost.NewClosedWindow(
		time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 4, 15, 0, 0, 0, 0, time.UTC),
	)

	tests := []struct {
		name         string
		stepRaw      string
		accumulateBy opencost.AccumulateOption
		expected     time.Duration
		expectErr    bool
	}{
		{
			name:         "unset step defaults from weekly accumulate",
			stepRaw:      "",
			accumulateBy: opencost.AccumulateOptionWeek,
			expected:     7 * 24 * time.Hour,
		},
		{
			name:         "monthly step keyword supported",
			stepRaw:      "month",
			accumulateBy: opencost.AccumulateOptionNone,
			expected:     24 * time.Hour,
		},
		{
			name:         "weekly step keyword supported",
			stepRaw:      "week",
			accumulateBy: opencost.AccumulateOptionWeek,
			expected:     7 * 24 * time.Hour,
		},
		{
			name:         "day shorthand duration supported",
			stepRaw:      "1d",
			accumulateBy: opencost.AccumulateOptionNone,
			expected:     24 * time.Hour,
		},
		{
			name:         "week shorthand duration supported",
			stepRaw:      "1w",
			accumulateBy: opencost.AccumulateOptionNone,
			expected:     7 * 24 * time.Hour,
		},
		{
			name:         "invalid duration errors",
			stepRaw:      "not-a-duration",
			accumulateBy: opencost.AccumulateOptionNone,
			expectErr:    true,
		},
		{
			name:         "zero duration errors",
			stepRaw:      "0s",
			accumulateBy: opencost.AccumulateOptionNone,
			expectErr:    true,
		},
		{
			name:         "bare zero errors",
			stepRaw:      "0",
			accumulateBy: opencost.AccumulateOptionAll,
			expectErr:    true,
		},
		{
			name:         "negative duration errors",
			stepRaw:      "-1h",
			accumulateBy: opencost.AccumulateOptionNone,
			expectErr:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			values := url.Values{}
			if tc.stepRaw != "" {
				values.Set("step", tc.stepRaw)
			}
			qp := httputil.NewQueryParams(values)
			got, err := resolveStepFromQuery(qp, window, tc.accumulateBy)
			if tc.expectErr && err == nil {
				t.Fatalf("expected error but got nil")
			}
			if tc.expectErr {
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
			if got != tc.expected {
				t.Fatalf("expected %v, got %v", tc.expected, got)
			}
		})
	}
}

func TestWeeklyAccumulateTwoWeeksProducesTwoSets(t *testing.T) {
	start := time.Date(2026, 4, 5, 0, 0, 0, 0, time.UTC) // Sunday
	end := start.Add(14 * 24 * time.Hour)
	requestedStep := end.Sub(start)

	accumulateBy, err := resolveAccumulateOption(opencost.AccumulateOptionNone, string(opencost.AccumulateOptionWeek))
	if err != nil {
		t.Fatalf("unexpected error resolving accumulate option: %s", err)
	}
	step := resolveStepForAccumulate(requestedStep, accumulateBy)
	if step != 24*time.Hour {
		t.Fatalf("expected daily step for weekly accumulation, got %v", step)
	}

	asr := opencost.NewAllocationSetRange()
	for ts := start; ts.Before(end); ts = ts.Add(step) {
		next := ts.Add(step)
		as := opencost.NewAllocationSet(ts, next)
		as.Set(opencost.NewMockUnitAllocation("workload", ts, step, nil))
		asr.Append(as)
	}

	weekly, err := asr.Accumulate(opencost.AccumulateOptionWeek)
	if err != nil {
		t.Fatalf("unexpected weekly accumulate error: %s", err)
	}

	if len(weekly.Allocations) != 2 {
		t.Fatalf("expected 2 weekly sets from 2 weeks of data, got %d", len(weekly.Allocations))
	}

	for i, as := range weekly.Allocations {
		if got := as.Window.Duration(); got != 7*24*time.Hour {
			t.Fatalf("set %d expected 7d window, got %s", i, got)
		}
	}
}

func TestResolveQueryWindowForAccumulate_WeekRoundsToCalendarWeeks(t *testing.T) {
	start := time.Date(2026, 4, 6, 0, 0, 0, 0, time.UTC) // Monday
	end := start.Add(14 * 24 * time.Hour)
	window := opencost.NewClosedWindow(start, end)

	got, err := resolveQueryWindowForAccumulate(window, opencost.AccumulateOptionWeek)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	expectedStart := time.Date(2026, 4, 5, 0, 0, 0, 0, time.UTC) // Sunday
	expectedEnd := time.Date(2026, 4, 26, 0, 0, 0, 0, time.UTC)  // Sunday after 3 calendar weeks
	if !got.Start().Equal(expectedStart) {
		t.Fatalf("expected rounded start %s, got %s", expectedStart, got.Start())
	}
	if !got.End().Equal(expectedEnd) {
		t.Fatalf("expected rounded end %s, got %s", expectedEnd, got.End())
	}
}

func TestTrimAllocationSetRangeToRequestWindow(t *testing.T) {
	requestStart := time.Date(2026, 4, 13, 0, 0, 0, 0, time.UTC)
	requestEnd := time.Date(2026, 4, 26, 0, 0, 0, 0, time.UTC)
	requestWindow := opencost.NewClosedWindow(requestStart, requestEnd)

	before := opencost.NewAllocationSet(
		time.Date(2026, 4, 5, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC),
	)
	overlap := opencost.NewAllocationSet(
		time.Date(2026, 4, 12, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 4, 19, 0, 0, 0, 0, time.UTC),
	)
	inside := opencost.NewAllocationSet(
		time.Date(2026, 4, 19, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 4, 26, 0, 0, 0, 0, time.UTC),
	)
	after := opencost.NewAllocationSet(
		time.Date(2026, 4, 26, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 5, 3, 0, 0, 0, 0, time.UTC),
	)

	asr := opencost.NewAllocationSetRange(before, overlap, inside, after)
	asr.FromStore = "test-store"
	trimmed := trimAllocationSetRangeToRequestWindow(asr, requestWindow)

	if len(trimmed.Allocations) != 2 {
		t.Fatalf("expected 2 overlapping sets, got %d", len(trimmed.Allocations))
	}
	if !trimmed.Allocations[0].Start().Equal(overlap.Start()) {
		t.Fatalf("expected first set to start at %s, got %s", overlap.Start(), trimmed.Allocations[0].Start())
	}
	if !trimmed.Allocations[1].Start().Equal(inside.Start()) {
		t.Fatalf("expected second set to start at %s, got %s", inside.Start(), trimmed.Allocations[1].Start())
	}
	if trimmed.FromStore != asr.FromStore {
		t.Fatalf("expected FromStore to be preserved")
	}
}

// invalidWindowRequest builds a GET request to the given path with an
// unparseable window parameter.
func invalidWindowRequest(path string) *http.Request {
	r, _ := http.NewRequest(http.MethodGet, path+"?window=notawindow", nil)
	return r
}

// The handlers must return immediately after writing the 400 for an invalid
// window. Before the fix, execution continued with a zero-value Window: the
// nil Model here would have caused a panic instead of a clean 400.
func TestComputeAllocationHandler_InvalidWindow_Returns400(t *testing.T) {
	a := &Accesses{}

	w := httptest.NewRecorder()
	a.ComputeAllocationHandler(w, invalidWindowRequest("/allocation"), httprouter.Params{})

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, w.Code)
	}
	if !strings.Contains(w.Body.String(), "Invalid 'window' parameter") {
		t.Fatalf("expected invalid window error in body, got: %q", w.Body.String())
	}
}

func TestComputeAllocationHandler_MissingWindow_Returns400(t *testing.T) {
	a := &Accesses{}

	r, _ := http.NewRequest(http.MethodGet, "/allocation", nil)
	w := httptest.NewRecorder()
	a.ComputeAllocationHandler(w, r, httprouter.Params{})

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, w.Code)
	}
}

func TestComputeAllocationHandlerSummary_InvalidWindow_Returns400(t *testing.T) {
	a := &Accesses{}

	w := httptest.NewRecorder()
	a.ComputeAllocationHandlerSummary(w, invalidWindowRequest("/allocation/summary"), httprouter.Params{})

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, w.Code)
	}
	if !strings.Contains(w.Body.String(), "Invalid 'window' parameter") {
		t.Fatalf("expected invalid window error in body, got: %q", w.Body.String())
	}
}

// A step of zero or less never advances the query loop, so the handlers must
// reject it with a 400 before reaching the (nil, in this test) Model.
func TestAllocationHandlers_NonPositiveStep_Returns400(t *testing.T) {
	a := &Accesses{}
	handlers := map[string]func(http.ResponseWriter, *http.Request, httprouter.Params){
		"/allocation":         a.ComputeAllocationHandler,
		"/allocation/summary": a.ComputeAllocationHandlerSummary,
	}

	for path, handler := range handlers {
		for _, step := range []string{"0s", "-1h"} {
			t.Run(path+"?step="+step, func(t *testing.T) {
				r, _ := http.NewRequest(http.MethodGet, path+"?window=7d&step="+step, nil)
				w := httptest.NewRecorder()
				handler(w, r, httprouter.Params{})

				if w.Code != http.StatusBadRequest {
					t.Fatalf("expected status %d, got %d", http.StatusBadRequest, w.Code)
				}
				if !strings.Contains(w.Body.String(), "greater than zero") {
					t.Fatalf("expected non-positive step error in body, got: %q", w.Body.String())
				}
			})
		}
	}
}

// A window or step count beyond the configured limits must be refused with a 400 before
// any (here nil) Model is touched, since each step costs a full allocation computation.
func TestAllocationHandlers_QueryLimits_Return400(t *testing.T) {
	t.Setenv(sysenv.MaxQueryWindowEnvVar, "30d")
	t.Setenv(sysenv.MaxQueryStepsEnvVar, "100")

	a := &Accesses{}
	handlers := map[string]func(http.ResponseWriter, *http.Request, httprouter.Params){
		"/allocation":         a.ComputeAllocationHandler,
		"/allocation/summary": a.ComputeAllocationHandlerSummary,
	}

	queries := map[string]string{
		"window over the maximum":          "window=31d",
		"explicit window over max":         "window=2020-01-01T00:00:00Z,2024-01-01T00:00:00Z",
		"too many steps":                   "window=10d&step=1m",
		"too many accumulate steps":        "window=30d&accumulate=hour",
		"oversized step on a short window": "window=1h&step=24000h",
	}
	for path, handler := range handlers {
		for name, query := range queries {
			t.Run(path+"/"+name, func(t *testing.T) {
				r, _ := http.NewRequest(http.MethodGet, path+"?"+query, nil)
				w := httptest.NewRecorder()
				handler(w, r, httprouter.Params{})

				if w.Code != http.StatusBadRequest {
					t.Fatalf("expected status %d, got %d (body %q)", http.StatusBadRequest, w.Code, w.Body.String())
				}
			})
		}
	}
}

// Accumulating by calendar unit rounds the requested window out to calendar boundaries. The limits apply
// to what was requested, so ordinary requests are not refused for the rounding.
func TestValidateAllocationQueryWindow(t *testing.T) {
	t.Setenv(sysenv.MaxQueryWindowEnvVar, "")
	t.Setenv(sysenv.MaxQueryStepsEnvVar, "")

	t.Run("a year of monthly accumulation ending mid-month is accepted", func(t *testing.T) {
		end := time.Date(2024, 6, 20, 0, 0, 0, 0, time.UTC)
		window := opencost.NewClosedWindow(end.Add(-365*24*time.Hour), end)

		qw, err := validateAllocationQueryWindow(window, 24*time.Hour, opencost.AccumulateOptionMonth)
		if err != nil {
			t.Fatalf("one-year monthly query was rejected: %v", err)
		}
		// 2023-06-21 .. 2024-06-20 rounds out to whole months: 2023-06-01 .. 2024-07-01.
		if want := time.Date(2023, 6, 1, 0, 0, 0, 0, time.UTC); !qw.Start().Equal(want) {
			t.Errorf("expanded start = %s, want %s", qw.Start(), want)
		}
		if want := time.Date(2024, 7, 1, 0, 0, 0, 0, time.UTC); !qw.End().Equal(want) {
			t.Errorf("expanded end = %s, want %s", qw.End(), want)
		}
		if qw.Duration() <= sysenv.GetMaxQueryWindow() {
			t.Errorf("test setup: the expanded window (%s) should exceed the maximum (%s)", qw.Duration(), sysenv.GetMaxQueryWindow())
		}
	})

	t.Run("a year of quarterly accumulation is accepted", func(t *testing.T) {
		end := time.Date(2024, 6, 20, 0, 0, 0, 0, time.UTC)
		window := opencost.NewClosedWindow(end.Add(-365*24*time.Hour), end)
		if _, err := validateAllocationQueryWindow(window, 24*time.Hour, opencost.AccumulateOptionQuarter); err != nil {
			t.Fatalf("one-year quarterly query was rejected: %v", err)
		}
	})

	t.Run("no accumulation leaves the window alone", func(t *testing.T) {
		start := time.Date(2024, 3, 10, 5, 0, 0, 0, time.UTC)
		window := opencost.NewClosedWindow(start, start.Add(time.Hour))
		qw, err := validateAllocationQueryWindow(window, time.Hour, opencost.AccumulateOptionNone)
		if err != nil || !qw.Equal(window) {
			t.Errorf("expected the window back unchanged, got %s, %v", qw, err)
		}
	})

	t.Run("the requested window is still limited", func(t *testing.T) {
		start := time.Date(2022, 1, 1, 0, 0, 0, 0, time.UTC)
		window := opencost.NewClosedWindow(start, start.Add(400*24*time.Hour))
		if _, err := validateAllocationQueryWindow(window, 24*time.Hour, opencost.AccumulateOptionMonth); err == nil {
			t.Error("a 400 day window was accepted")
		}
	})

	t.Run("the requested step count is still limited", func(t *testing.T) {
		t.Setenv(sysenv.MaxQueryStepsEnvVar, "10")
		start := time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC)
		window := opencost.NewClosedWindow(start, start.Add(30*24*time.Hour))
		if _, err := validateAllocationQueryWindow(window, 24*time.Hour, opencost.AccumulateOptionMonth); err == nil {
			t.Error("30 daily steps were accepted with a limit of 10")
		}
	})

	t.Run("an oversized step is limited", func(t *testing.T) {
		start := time.Date(2024, 3, 10, 5, 0, 0, 0, time.UTC)
		window := opencost.NewClosedWindow(start, start.Add(time.Hour))
		if _, err := validateAllocationQueryWindow(window, 24000*time.Hour, opencost.AccumulateOptionNone); err == nil {
			t.Error("a 24000h step on a 1h window was accepted")
		}
	})

	t.Run("an open window is rejected", func(t *testing.T) {
		start := time.Date(2024, 3, 10, 5, 0, 0, 0, time.UTC)
		if _, err := validateAllocationQueryWindow(opencost.NewWindow(&start, nil), time.Hour, opencost.AccumulateOptionNone); err == nil {
			t.Error("open window was accepted")
		}
	})
}

// QueryAllocation is also reached from MCP and autocomplete, so it enforces the limits itself, before
// touching any data (here the CostModel is empty).
func TestQueryAllocation_RejectsOversizedStep(t *testing.T) {
	start := time.Date(2024, 3, 10, 5, 0, 0, 0, time.UTC)
	window := opencost.NewClosedWindow(start, start.Add(time.Hour))

	_, err := (&CostModel{}).QueryAllocation(window, 24000*time.Hour, nil, false, false, false, false, false, opencost.AccumulateOptionNone, false, "")
	if !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest, got %v", err)
	}
}

// Once the context is done (the write deadline passed, or the client left) no further step is computed. The
// CostModel is empty here, so computing a step at all would panic.
func TestQueryAllocationContext_StopsWhenContextIsDone(t *testing.T) {
	start := time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC)
	window := opencost.NewClosedWindow(start, start.Add(48*time.Hour))

	for name, cause := range map[string]func() (context.Context, context.CancelFunc){
		"canceled": func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		},
		"deadline passed": func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := cause()
			defer cancel()

			_, err := (&CostModel{}).QueryAllocationContext(ctx, window, 24*time.Hour, nil, false, false, false, false, false, opencost.AccumulateOptionNone, false, "")
			if err == nil {
				t.Fatal("expected an error once the context is done")
			}
			if !errors.Is(err, ctx.Err()) {
				t.Errorf("error %v does not wrap the context error %v", err, ctx.Err())
			}
			if errors.Is(err, ErrBadRequest) {
				t.Errorf("a stopped query is not a bad request: %v", err)
			}
		})
	}
}

func TestComputeAllocationHandlerSummary_StopsWhenRequestContextIsDone(t *testing.T) {
	a := &Accesses{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r, _ := http.NewRequestWithContext(ctx, http.MethodGet, "/allocation/summary?window=2d&step=1d&aggregate=namespace", nil)
	w := httptest.NewRecorder()
	a.ComputeAllocationHandlerSummary(w, r, httprouter.Params{})

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected status %d, got %d: %s", http.StatusInternalServerError, w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "stopped") {
		t.Errorf("expected the response to say the query was stopped, got %s", w.Body.String())
	}
}

func TestAllocationRequestContext_EndsAtWriteDeadline(t *testing.T) {
	r, _ := http.NewRequest(http.MethodGet, "/allocation", nil)
	ctx, cancel := allocationRequestContext(r)
	defer cancel()

	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("request context has no deadline")
	}
	if remaining := time.Until(deadline); remaining > httpserver.WriteTimeout || remaining < httpserver.WriteTimeout-time.Minute {
		t.Errorf("deadline is %s away, want about %s", remaining, httpserver.WriteTimeout)
	}
}

func TestComputeAllocationHandlerSummary_MissingWindow_Returns400(t *testing.T) {
	a := &Accesses{}

	r, _ := http.NewRequest(http.MethodGet, "/allocation/summary", nil)
	w := httptest.NewRecorder()
	a.ComputeAllocationHandlerSummary(w, r, httprouter.Params{})

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d", http.StatusBadRequest, w.Code)
	}
}

func TestResolveQueryWindowForAccumulate_WeekKeepsPartialWeekAfterSundayMidnight(t *testing.T) {
	start := time.Date(2026, 4, 5, 0, 0, 0, 0, time.UTC) // Sunday
	end := time.Date(2026, 4, 19, 0, 30, 0, 0, time.UTC) // Sunday, 30 minutes past midnight
	window := opencost.NewClosedWindow(start, end)

	got, err := resolveQueryWindowForAccumulate(window, opencost.AccumulateOptionWeek)
	if err != nil {
		t.Fatalf("unexpected error: %s", err)
	}

	expectedEnd := time.Date(2026, 4, 26, 0, 0, 0, 0, time.UTC) // Sunday after the partial week
	if !got.End().Equal(expectedEnd) {
		t.Fatalf("expected rounded end %s, got %s", expectedEnd, got.End())
	}
}
