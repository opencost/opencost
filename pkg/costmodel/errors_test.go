package costmodel

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/core/pkg/opencost"
)

func TestQueryAllocation_PARCWithoutIdle_IsBadRequest(t *testing.T) {
	end := time.Now().UTC().Truncate(time.Hour)
	window := opencost.NewClosedWindow(end.Add(-24*time.Hour), end)

	cm := &CostModel{}
	_, err := cm.QueryAllocation(window, time.Hour, nil, false, false, true, false, false, opencost.AccumulateOptionNone, false, "")
	if err == nil {
		t.Fatal("expected error when includeProportionalAssetResourceCosts is set without includeIdle")
	}
	if !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected error to wrap ErrBadRequest, got: %v", err)
	}

	want := "bad request - includeIdle must be set true if includeProportionalAssetResourceCosts is true"
	if err.Error() != want {
		t.Fatalf("error message changed:\n got: %q\nwant: %q", err.Error(), want)
	}
}

// A malformed filter is client input error: it must wrap ErrBadRequest and is
// rejected before any data source is queried (the zero-value CostModel here
// has none).
func TestQueryAllocation_MalformedFilter_IsBadRequest(t *testing.T) {
	end := time.Now().UTC().Truncate(time.Hour)
	window := opencost.NewClosedWindow(end.Add(-24*time.Hour), end)

	cm := &CostModel{}
	_, err := cm.QueryAllocation(window, time.Hour, nil, false, false, false, false, false, opencost.AccumulateOptionNone, false, `namespace:"unterminated`)
	if err == nil {
		t.Fatal("expected error for malformed filter")
	}
	if !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected error to wrap ErrBadRequest, got: %v", err)
	}
	if !strings.HasPrefix(err.Error(), "bad request - invalid filter: ") {
		t.Fatalf("unexpected error message: %q", err.Error())
	}
}

// QueryAllocation errors wrapping ErrBadRequest must be mapped to HTTP 400 by
// the handler rather than 500.
func TestComputeAllocationHandler_BadRequestError_Returns400(t *testing.T) {
	a := &Accesses{Model: &CostModel{}}

	r := httptest.NewRequest(http.MethodGet, "/allocation?window=1d&filter=unterminated", nil)
	w := httptest.NewRecorder()
	a.ComputeAllocationHandler(w, r, httprouter.Params{})

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected status %d, got %d: %s", http.StatusBadRequest, w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "bad request - invalid filter:") {
		t.Fatalf("expected bad request, got: %q", w.Body.String())
	}
}
