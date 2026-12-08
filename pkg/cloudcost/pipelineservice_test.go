package cloudcost

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/julienschmidt/httprouter"
	"github.com/opencost/opencost/pkg/cloud/config"
)

func newTestPipelineService() *PipelineService {
	repo := NewMemoryRepository()
	controller := config.NewMemoryController(nil)
	return NewPipelineService(repo, controller, DefaultIngestorConfiguration())
}

func TestPipelineService_Status_DoesNotPanicOnMissingDependencies(t *testing.T) {
	cases := map[string]*PipelineService{
		"nil service":              nil,
		"nil controller":           {ingestionManager: &IngestionManager{ingestors: map[string]*ingestor{}}},
		"nil ingestion manager":    {configController: config.NewMemoryController(nil)},
		"empty service":            {},
		"fully constructed (idle)": newTestPipelineService(),
	}
	for name, svc := range cases {
		t.Run(name, func(t *testing.T) {
			statuses := svc.Status()
			if statuses == nil {
				t.Error("Status() must return a non-nil slice so it encodes as []")
			}
		})
	}
}

func TestGetCloudCostStatusHandler(t *testing.T) {
	h := newTestPipelineService().GetCloudCostStatusHandler()
	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest(http.MethodGet, "/cloudCost/status", nil), nil)
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
	}

	var nilSvc *PipelineService
	rec = httptest.NewRecorder()
	nilSvc.GetCloudCostStatusHandler()(rec, httptest.NewRequest(http.MethodGet, "/cloudCost/status", nil), nil)
	if rec.Code != http.StatusNotImplemented {
		t.Errorf("nil service status = %d, want 501", rec.Code)
	}
}

func TestGetCloudCostRepairHandler_Window(t *testing.T) {
	h := newTestPipelineService().GetCloudCostRepairHandler()

	tests := []struct {
		name  string
		query string
		want  int
	}{
		// a missing window used to dereference a nil Start()
		{"missing window", "", http.StatusBadRequest},
		{"unparsable window", "?window=garbage", http.StatusBadRequest},
		{"open window", "?window=2024-01-01T00:00:00Z,", http.StatusBadRequest},
		{"window over the maximum", "?window=2000-01-01T00:00:00Z,2024-01-01T00:00:00Z", http.StatusBadRequest},
		{"valid window, unknown integration", "?window=2024-01-01T00:00:00Z,2024-01-02T00:00:00Z&integrationKey=nope", http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h(rec, httptest.NewRequest(http.MethodPost, "/cloudCost/repair"+tt.query, nil), httprouter.Params{})
			if rec.Code != tt.want {
				t.Errorf("status = %d, want %d (body %q)", rec.Code, tt.want, rec.Body.String())
			}
		})
	}
}
