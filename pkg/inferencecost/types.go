package inferencecost

import (
	"time"

	"github.com/opencost/opencost/core/pkg/attribution"
	"github.com/opencost/opencost/core/pkg/log"
)

// CostBasis defines whether costs are usage-based or allocation-based.
type CostBasis string

const (
	// CostBasisUsage measures actual resource consumption only.
	// Does not reconcile to the infrastructure bill — idle and waste are unattributed.
	CostBasisUsage CostBasis = "usage"

	// CostBasisAllocation measures max(request,usage) × runtime × price plus idle
	// (ShareWeighted) and shared infra (EPP, gateway). Reconciles to the bill.
	CostBasisAllocation CostBasis = "allocation"
)

// AllocationMethod indicates how the input/output cost split was computed.
type AllocationMethod string

const (
	// AllocationMethodComputeTime splits costs proportionally by vLLM prefill and
	// decode time. inputCostPerMillionTokens uses PromptTokens as the denominator
	// (delivered tokens); see cacheSavingsFraction for KV cache benefit.
	AllocationMethodComputeTime AllocationMethod = "compute_time"

	// AllocationMethodPrefixCachingOff splits by input / output token time; prefix
	// caching is explicitly disabled on the vLLM instance. cacheSavingsFraction
	// will be zero by configuration, not by absence of cache hits.
	AllocationMethodPrefixCachingOff AllocationMethod = "prefix_caching_off"

	// AllocationMethodMultiplier splits using a fixed output/input cost multiplier
	// (vLLM timing metrics unavailable).
	AllocationMethodMultiplier AllocationMethod = "multiplier"
)

// prefillDominanceWarnThreshold is the prefill share of total processing time
// above which the compute-time split is logged as suspicious. Diagnostic only —
// the split is still applied, since a prefill-dominant share is legitimate for
// workloads with long prompts and very short generations.
const prefillDominanceWarnThreshold = 0.5

// InferenceCostProperties identifies a unique inference cost entity.
type InferenceCostProperties struct {
	ModelName      string
	ModelVersion   string
	Namespace      string
	Cluster        string
	Pod            string
	Controller     string
	ControllerKind string
	Container      string
	WorkloadType   string

	// Attribution dimensions (empty when not broken down by dimension)
	UserID     string
	TenantID   string
	WorkloadID string
}

// InferenceCost holds all cost data for a single model/namespace over a
// collection interval.
type InferenceCost struct {
	Properties InferenceCostProperties

	// Window is the time range over which these costs were collected.
	// Used to normalize total costs to hourly rates for Prometheus metrics.
	Window struct {
		Start time.Time
		End   time.Time
	}

	// Costs from OpenCost allocation layer.
	// AllocationTotalCost = max(request,usage)×price + idle share + shared infra share.
	AllocationTotalCost float64
	// UsageTotalCost = actual_usage×price only; does not reconcile to bill.
	UsageTotalCost float64

	// Token counts from vLLM Prometheus metrics.
	PromptTokens     float64
	GenerationTokens float64
	TotalTokens      float64

	// PromptTokenOverage and GenerationTokenOverage are set only on the
	// __unmetered__ remainder row: how far the dimension rows' attributed
	// tokens exceeded the model's engine tokens in this window (zero when
	// they did not). Sub-window attribution computes the remainder per
	// sub-window, and a request whose producer counter and engine counter
	// were scraped into different sub-windows yields a remainder in one and
	// an equal over-attribution in the next. Costs cancel across the merge
	// (the over-attributing sub-window is clamped), but token remainders
	// would sum without their cancelling overages, so both travel with the
	// remainder row and the merge applies net = remainder - overage.
	PromptTokenOverage     float64
	GenerationTokenOverage float64

	// ClampDeficitIn and ClampDeficitOut are set only on the __unmetered__
	// remainder row, per cost basis: the input and output cost the
	// over-attribution clamp took from the attributed rows of THIS window
	// (zero when no clamp ran). They are the provenance for the net's cost
	// redistribution: the merge returns exactly this amount to the
	// attributed rows, bounded by the remainder's own cost. Without them the
	// redistribution can only infer from token counts, which both moves cost
	// when no clamp happened (directional skew without total excess) and
	// moves persistent cost from tokenless sub-windows that was never
	// clamped.
	ClampDeficitIn  map[CostBasis]float64
	ClampDeficitOut map[CostBasis]float64

	// Processing times from vLLM Prometheus metrics (seconds in collection window).
	InputProcessingTime  float64
	OutputProcessingTime float64

	// ActiveTime is the wall-clock seconds during which the engine was actively
	// processing requests (duty cycle from vllm:num_requests_running > 0). Unlike
	// InputProcessingTime + OutputProcessingTime, ActiveTime does not scale with
	// request concurrency and is bounded by wall-clock time.
	ActiveTime      float64
	ActiveTimeKnown bool

	// KV cache data from vLLM Prometheus metrics.
	// CachedTokens is the number of prompt tokens served from the KV cache,
	// sourced directly from vllm:prefix_cache_hits_total (token-level counter).
	// Zero when the metric is unavailable.
	CachedTokens float64
	// PrefixCachingEnabled reflects the enable_prefix_caching label from
	// vllm:cache_config_info. False when the metric is absent.
	PrefixCachingEnabled bool
	// CacheConfigKnown is true when vllm:cache_config_info was successfully
	// joined for this model. When false, PrefixCachingEnabled is meaningless.
	CacheConfigKnown bool

	// EffectiveInputTokens is PromptTokens - CachedTokens when cache correction
	// is enabled, otherwise equals PromptTokens.
	EffectiveInputTokens float64

	// CacheSavingsFraction is CachedTokens / PromptTokens, clamped to [0, 1].
	// Represents the fraction of prompt tokens served from the KV cache. Zero
	// when PromptTokens is zero or prefix caching is disabled. The raw ratio can
	// exceed 1 in high-reuse workloads; see apitypes.go for the full explanation.
	CacheSavingsFraction float64

	// InputCost and OutputCost are the dollar amounts attributed to input and
	// output processing respectively.
	InputCost  map[CostBasis]float64
	OutputCost map[CostBasis]float64

	// AllocationMethod records which input/output split path was used.
	AllocationMethod AllocationMethod

	// Derived cost-per-million-token metrics, keyed by CostBasis.
	// Blended (input+output together), using TotalTokens as denominator.
	CostPerMillionTokens map[CostBasis]float64
	// Per-million input tokens, using PromptTokens as denominator.
	InputCostPerMillionTokens map[CostBasis]float64
	// Per-million output tokens, using GenerationTokens as denominator.
	OutputCostPerMillionTokens map[CostBasis]float64

	// Estimated subtotals from attribution series
	EstimatedPromptTokens     float64
	EstimatedCompletionTokens float64

	// Approximate indicates whether this cost entry was resolved by proportional split or over-attribution scaling.
	Approximate bool

	Timestamp time.Time
}

// ProducerScope and ProducerMapping are the attribution producer-mapping
// configuration, shared with the metrics sources that query attribution
// series. The definition lives in core/pkg/attribution so the collector and
// the sources parse the same file format with one implementation; the
// aliases preserve this package's exported API.
type ProducerScope = attribution.ProducerScope

type ProducerMapping = attribution.ProducerMapping

// Config holds configuration for the inference cost collector.
type Config struct {
	// PrometheusURL is the Prometheus server endpoint for vLLM metric queries.
	PrometheusURL string

	// CollectionInterval is how often metrics are collected.
	// Configurable via INFERENCE_COLLECTION_INTERVAL environment variable.
	// Default is 2 minutes to match the core metrics emitter query window.
	CollectionInterval time.Duration

	// Enabled controls whether the inference cost collector runs.
	Enabled bool

	// ModelLabel is the Kubernetes pod label whose value equals the vLLM
	// model_name metric label. Used to aggregate allocation costs by model.
	ModelLabel string

	// SharedInfraLabel and SharedInfraLabelValue identify shared inference
	// infrastructure pods (EPP, gateway) that lack ModelLabel.
	SharedInfraLabel      string
	SharedInfraLabelValue string

	// AllocationMode controls the input/output split method.
	// "compute_time" uses vLLM timing metrics (preferred).
	// "multiplier" uses a fixed ratio (fallback).
	AllocationMode string

	// OutputTokenCostMultiplier is the output/input cost ratio used when
	// AllocationMode is "multiplier".
	OutputTokenCostMultiplier float64

	// Attribution settings
	AttributionEnabled                  bool
	AttributionConfigPath               string
	AttributionInputTokensSeries        string
	AttributionOutputTokensSeries       string
	AttributionInputTokensEstSeries     string
	AttributionOutputTokensEstSeries    string
	AttributionTenantLabel              string
	AttributionWorkloadLabel            string
	AttributionUserLabel                string
	AttributionModelLabel               string
	AttributionNamespaceLabel           string
	AttributionNamespaceMap             string
	AttributionUserSentinel             string
	AttributionIdentitySentinel         string
	AttributionCoverageThreshold        float64
	AttributionOverattributionTolerance float64
	AttributionReferenceEngine          string
	AttributionUserAggregationEnabled   bool

	// MaxAttributionStep bounds the sub-step duration used for dimension
	// attribution over long windows. Token-proportional attribution is only
	// fair while the per-token rate is roughly constant, so windows that
	// request attribution dimensions are divided into sub-steps of at most
	// this length; cost incurred in sub-steps with no attributed traffic
	// cannot be smeared onto token senders active elsewhere in the window.
	// Configurable via INFERENCE_COST_MAX_STEP. Default 5 minutes.
	//
	// The effective value is always a whole multiple of the allocation
	// resolution (PROMETHEUS_QUERY_RESOLUTION_SECONDS): DefaultConfig snaps
	// a configured value that is not, because sub-step boundaries must land
	// on the resolution buckets for the per-sub-window allocation costs to
	// be additive (see snapMaxAttributionStep).
	MaxAttributionStep time.Duration

	// AttributionIdleWorkloadID optionally names the workload that owns idle
	// (non-token-driven) engine cost — e.g. a keep-alive workload holding
	// engine capacity between bursts. When empty, idle cost is reported under
	// the "__idle__" sentinel tenant. Configurable via
	// INFERENCE_ATTRIBUTION_IDLE_WORKLOAD_ID.
	AttributionIdleWorkloadID string
}

const (
	AllocationModeComputeTime = "compute_time"
	AllocationModeMultiplier  = "multiplier"

	defaultOutputTokenCostMultiplier = 2.5
	defaultModelLabel                = "llm-d.ai/model"
	defaultSharedInfraLabel          = "llm-d.ai/inference-shared"
	defaultSharedInfraLabelValue     = "true"
)

// DefaultConfig returns a Config populated from environment variables via the
// env package. Callers should check Enabled before starting the collector.
// snappedMaxAttributionStep reads the configured sub-step maximum and rounds
// it up to a whole multiple of the allocation resolution, logging a warning
// when the configured value had to be adjusted. An unset (or non-positive)
// value is replaced by the default BEFORE snapping: the default handling in
// attributionSubStep substitutes 5m after the fact, which would otherwise
// bypass the snapping and cut sub-windows across resolution buckets whenever
// the resolution is coarser (e.g. 5m sub-steps against 10m buckets).
func snappedMaxAttributionStep() time.Duration {
	step := getInferenceCostMaxStep()
	if step <= 0 {
		step = defaultMaxAttributionStep
	}
	resolution := getPrometheusQueryResolution()
	snapped := snapMaxAttributionStep(step, resolution)
	if snapped != step {
		log.Warnf("InferenceCost: INFERENCE_COST_MAX_STEP=%s is not a multiple of the allocation "+
			"resolution PROMETHEUS_QUERY_RESOLUTION_SECONDS=%s; using %s so sub-step boundaries "+
			"stay on resolution buckets and per-sub-window allocation costs stay additive",
			step, resolution, snapped)
	}
	return snapped
}

// snapMaxAttributionStep rounds step up to the smallest multiple of
// resolution that is at least as long. Sub-step boundaries must land on the
// allocation layer's resolution buckets: each sub-window issues its own
// allocation query, and the layer drops the trailing partial bucket of every
// window, so a sub-step that cuts across buckets makes the per-sub-window
// costs non-additive and undercharges even continuously running pods. A
// sub-step finer than the resolution buys nothing — allocation costs cannot
// be resolved finer than their buckets — so rounding up loses no precision.
// Non-positive inputs are returned unchanged (the caller substitutes the
// default before snapping).
func snapMaxAttributionStep(step, resolution time.Duration) time.Duration {
	if step <= 0 || resolution <= 0 {
		return step
	}
	if step%resolution == 0 {
		return step
	}
	return ((step + resolution - 1) / resolution) * resolution
}

func DefaultConfig() *Config {
	return &Config{
		PrometheusURL:                       getPrometheusURL(),
		CollectionInterval:                  getCollectionInterval(),
		Enabled:                             isInferenceCostEnabled(),
		ModelLabel:                          getModelLabel(),
		SharedInfraLabel:                    getSharedInfraLabel(),
		SharedInfraLabelValue:               getSharedInfraLabelValue(),
		AllocationMode:                      AllocationModeComputeTime,
		OutputTokenCostMultiplier:           defaultOutputTokenCostMultiplier,
		AttributionEnabled:                  isInferenceAttributionEnabled(),
		AttributionConfigPath:               getAttributionConfigPath(),
		AttributionInputTokensSeries:        getAttributionInputTokensSeries(),
		AttributionOutputTokensSeries:       getAttributionOutputTokensSeries(),
		AttributionInputTokensEstSeries:     getAttributionInputTokensEstimatedSeries(),
		AttributionOutputTokensEstSeries:    getAttributionOutputTokensEstimatedSeries(),
		AttributionTenantLabel:              getAttributionTenantLabel(),
		AttributionWorkloadLabel:            getAttributionWorkloadLabel(),
		AttributionUserLabel:                getAttributionUserLabel(),
		AttributionModelLabel:               getAttributionModelLabel(),
		AttributionNamespaceLabel:           getAttributionNamespaceLabel(),
		AttributionNamespaceMap:             getAttributionNamespaceMap(),
		AttributionUserSentinel:             getAttributionUserSentinel(),
		AttributionIdentitySentinel:         getAttributionIdentitySentinel(),
		AttributionCoverageThreshold:        getAttributionCoverageThreshold(),
		AttributionOverattributionTolerance: getAttributionOverattributionTolerance(),
		AttributionReferenceEngine:          getAttributionReferenceEngine(),
		AttributionUserAggregationEnabled:   isInferenceAttributionUserAggregationEnabled(),
		MaxAttributionStep:                  snappedMaxAttributionStep(),
		AttributionIdleWorkloadID:           getAttributionIdleWorkloadID(),
	}
}
