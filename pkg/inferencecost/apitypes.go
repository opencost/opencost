package inferencecost

import (
	"github.com/opencost/opencost/core/pkg/opencost"
)

// InferenceCostResponse is the flat, per-cost-basis API representation of
// inference costs for a single model/namespace in a time window. It is
// projected from the internal InferenceCost struct (which stores costs keyed
// by CostBasis) so that the JSON output matches the design doc shape exactly.
type InferenceCostResponse struct {
	Properties InferenceCostAPIProperties `json:"properties"`
	Window     opencost.Window            `json:"window"`

	// CostBasis identifies whether these costs are usage-based or
	// allocation-based. Set from the QueryRequest.
	CostBasis CostBasis `json:"costBasis"`

	// Total infrastructure cost for the window under the chosen cost basis.
	TotalCost float64 `json:"totalCost"`

	// Token counts from vLLM metrics.
	PromptTokens     float64 `json:"promptTokens"`
	GenerationTokens float64 `json:"generationTokens"`
	TotalTokens      float64 `json:"totalTokens"`

	// Blended cost per 1M delivered tokens (input + output together).
	CostPerMillionTokens float64 `json:"costPerMillionTokens"`

	// Input/output cost split. InputCost and OutputCost sum to TotalCost if the cost basis is allocation.
	InputCost  float64 `json:"inputCost"`
	OutputCost float64 `json:"outputCost"`

	// Per-million cost metrics for differentiated pricing.
	// InputCostPerMillionTokens uses PromptTokens as the denominator (all delivered
	// input tokens, including those served from KV cache).
	InputCostPerMillionTokens  float64 `json:"inputCostPerMillionTokens"`
	OutputCostPerMillionTokens float64 `json:"outputCostPerMillionTokens"`

	// CacheSavingsFraction is the fraction of prompt tokens served from the KV
	// cache (CachedTokens / PromptTokens, clamped to [0, 1]). Zero when prefix
	// caching is disabled (see allocationMethod) or when no cache hits occurred
	// in the window.
	//
	// Note: in workloads with heavy prefix reuse (e.g. benchmarks with long
	// shared system prompts), the raw ratio can exceed 1.0 because
	// vllm:prefix_cache_hits_total counts tokens retrieved from cache per
	// request — including prefixes established by earlier requests outside the
	// current window — while vllm:prompt_tokens_total only counts new input
	// tokens delivered in this window. The value is clamped to 1.0 in that case.
	CacheSavingsFraction float64 `json:"cacheSavingsFraction"`

	// cachedTokens is carried for aggregation recomputation of CacheSavingsFraction
	// and is not included in the JSON output.
	cachedTokens float64

	// promptTokenOverage and generationTokenOverage are carried on the
	// __unmetered__ remainder row for the sub-window merge (see
	// InferenceCost.PromptTokenOverage) and are not included in the JSON
	// output. computeStepWindow applies their net against PromptTokens /
	// GenerationTokens once all sub-windows are merged.
	promptTokenOverage     float64
	generationTokenOverage float64

	// clampDeficitIn and clampDeficitOut are the projection, onto this
	// response's cost basis, of the over-attribution clamp's cost deficit
	// (see InferenceCost.ClampDeficitIn): the amount the merge's cost
	// redistribution returns to the attributed rows. Not in the JSON output.
	clampDeficitIn  float64
	clampDeficitOut float64

	// AllocationMethod records which input/output cost-split path was used.
	// Informational; omitted when empty.
	AllocationMethod AllocationMethod `json:"allocationMethod,omitempty"`
}

// InferenceCostAPIProperties is the JSON-facing properties struct for API
// responses. It mirrors InferenceCostProperties but with explicit JSON tags
// matching the design doc field names.
type InferenceCostAPIProperties struct {
	ModelName      string `json:"modelName"`
	ModelVersion   string `json:"modelVersion,omitempty"`
	Namespace      string `json:"namespace"`
	Cluster        string `json:"cluster,omitempty"`
	Pod            string `json:"pod,omitempty"`
	Controller     string `json:"controller,omitempty"`
	ControllerKind string `json:"controllerKind,omitempty"`
	Container      string `json:"container,omitempty"`
	WorkloadType   string `json:"workloadType"` // currently always "inference"
	UserID         string `json:"user_id,omitempty"`
	TenantID       string `json:"tenant_id,omitempty"`
	WorkloadID     string `json:"workload_id,omitempty"`
	Approximate    bool   `json:"approximate,omitempty"`
}

// InferenceCostSet holds a collection of InferenceCostResponses for a single
// time window, keyed by aggregation key.
type InferenceCostSet struct {
	InferenceCosts map[string]*InferenceCostResponse `json:"inferenceCosts"`
	Window         opencost.Window                   `json:"window"`
}

// InferenceCostSetRange holds multiple InferenceCostSets covering a broader
// time range. Used for the /timeseries endpoint.
type InferenceCostSetRange struct {
	InferenceCostSets []*InferenceCostSet `json:"inferenceCostSets"`
	Window            opencost.Window     `json:"window"`
}

// newInferenceCostResponse projects a single InferenceCost into the flat
// per-basis API response type for the given window.
func newInferenceCostResponse(ic *InferenceCost, basis CostBasis, win opencost.Window) *InferenceCostResponse {
	var totalCost float64
	if basis == CostBasisUsage {
		totalCost = ic.UsageTotalCost
	} else {
		totalCost = ic.AllocationTotalCost
	}

	cpmt := ic.CostPerMillionTokens[basis]
	icpmt := ic.InputCostPerMillionTokens[basis]
	ocpmt := ic.OutputCostPerMillionTokens[basis]
	inputCost := ic.InputCost[basis]
	outputCost := ic.OutputCost[basis]

	return &InferenceCostResponse{
		Properties: InferenceCostAPIProperties{
			ModelName:      ic.Properties.ModelName,
			ModelVersion:   ic.Properties.ModelVersion,
			Namespace:      ic.Properties.Namespace,
			Cluster:        ic.Properties.Cluster,
			Pod:            ic.Properties.Pod,
			Controller:     ic.Properties.Controller,
			ControllerKind: ic.Properties.ControllerKind,
			Container:      ic.Properties.Container,
			WorkloadType:   ic.Properties.WorkloadType,
			UserID:         ic.Properties.UserID,
			TenantID:       ic.Properties.TenantID,
			WorkloadID:     ic.Properties.WorkloadID,
			Approximate:    ic.Approximate,
		},
		Window:                     win,
		CostBasis:                  basis,
		TotalCost:                  totalCost,
		PromptTokens:               ic.PromptTokens,
		GenerationTokens:           ic.GenerationTokens,
		TotalTokens:                ic.TotalTokens,
		CostPerMillionTokens:       cpmt,
		InputCost:                  inputCost,
		OutputCost:                 outputCost,
		InputCostPerMillionTokens:  icpmt,
		OutputCostPerMillionTokens: ocpmt,
		CacheSavingsFraction:       ic.CacheSavingsFraction,
		cachedTokens:               ic.CachedTokens,
		promptTokenOverage:         ic.PromptTokenOverage,
		generationTokenOverage:     ic.GenerationTokenOverage,
		clampDeficitIn:             ic.ClampDeficitIn[basis],
		clampDeficitOut:            ic.ClampDeficitOut[basis],
		AllocationMethod:           ic.AllocationMethod,
	}
}

// newInferenceCostSet creates an empty InferenceCostSet for the given window.
func newInferenceCostSet(win opencost.Window) *InferenceCostSet {
	return &InferenceCostSet{
		InferenceCosts: make(map[string]*InferenceCostResponse),
		Window:         win,
	}
}
