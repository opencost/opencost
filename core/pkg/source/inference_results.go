package source

// InferenceCacheConfig holds cache configuration for a model.
type InferenceCacheConfig struct {
	PrefixCachingEnabled bool
}

// InferenceTokensResult represents token counts.
// Used for prompt tokens, generation tokens, and cached tokens.
type InferenceTokensResult struct {
	// Values maps "model_name:namespace" to token count
	Values map[string]float64
}

// InferenceProcessingTimeResult represents processing time in seconds.
// Used for input processing time and output processing time.
type InferenceProcessingTimeResult struct {
	// Values maps "model_name:namespace" to processing time in seconds
	Values map[string]float64
}

// InferenceCacheConfigResult represents cache configuration.
type InferenceCacheConfigResult struct {
	// Configs maps "model_name:namespace" to cache configuration
	Configs map[string]*InferenceCacheConfig
}

// InferencePodModelResult is the model identity of one pod, taken from one
// aibom_pod_info series. A pod that serves several models has one result per
// model.
type InferencePodModelResult struct {
	// Cluster is the value of the configured cluster label, empty when the
	// series does not carry it.
	Cluster   string
	Namespace string
	Pod       string
	// Model is the model identity as the workload declares it.
	Model string
	// ServedModel is the name the model is served under (vLLM's
	// --served-model-name), empty when no alias is set.
	ServedModel string
}

// Made with Bob
