package customcost

import (
	"testing"
	"time"

	"github.com/opencost/opencost/core/pkg/model/pb"
	"github.com/opencost/opencost/core/pkg/opencost"
	ocplugin "github.com/opencost/opencost/core/pkg/plugin"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type coverageProbeSource struct {
	ocplugin.CustomCostSource
	responses []*pb.CustomCostResponse
}

func (s *coverageProbeSource) GetCustomCosts(
	_ *pb.CustomCostRequest,
) []*pb.CustomCostResponse {
	return s.responses
}

func newCoverageTestResponse(start, end time.Time, domain string) *pb.CustomCostResponse {
	return &pb.CustomCostResponse{
		Start:  timestamppb.New(start),
		End:    timestamppb.New(end),
		Domain: domain,
	}
}

func newCoverageTestIngestor(responses ...*pb.CustomCostResponse) *CustomCostIngestor {
	return &CustomCostIngestor{
		plugins: map[string]pluginConnector{
			"test-domain": &mockPluginConnector{
				protocol: &mockClientProtocol{
					dispenseResult: &coverageProbeSource{
						responses: responses,
					},
				},
			},
		},
		resolution: time.Hour,
		repo:       NewMemoryRepository(),
		coverage:   map[string]opencost.Window{},
	}
}

func TestCustomCostCoverageAfterFailedWrite(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)

	response := newCoverageTestResponse(start, end, "")

	if err := NewMemoryRepository().Put(response); err == nil {
		t.Fatal("expected repository write to fail")
	}

	ingestor := newCoverageTestIngestor(response)
	ingestor.BuildWindow(start, end)

	if window, exists := ingestor.Status().Coverage["test-domain"]; exists {
		t.Fatalf("coverage incorrectly updated after failed repository write: %v", window)
	}
}

func TestCustomCostCoverageAfterSuccessfulWrite(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)

	ingestor := newCoverageTestIngestor(
		newCoverageTestResponse(start, end, "test-domain"),
	)

	ingestor.BuildWindow(start, end)

	window, exists := ingestor.Status().Coverage["test-domain"]
	expected := opencost.NewClosedWindow(start, end)

	if !exists || !window.Equal(expected) {
		t.Fatalf("expected coverage %v, got %v", expected, window)
	}
}

func TestCustomCostCoverageAfterFailedThenSuccessfulWrite(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	middle := start.Add(time.Hour)
	end := middle.Add(time.Hour)

	ingestor := newCoverageTestIngestor(
		newCoverageTestResponse(start, middle, ""),
		newCoverageTestResponse(middle, end, "test-domain"),
	)

	ingestor.BuildWindow(start, end)

	window, exists := ingestor.Status().Coverage["test-domain"]
	expected := opencost.NewClosedWindow(middle, end)

	if !exists || !window.Equal(expected) {
		t.Fatalf("expected only successful write coverage %v, got %v", expected, window)
	}
}
