package prom

import "strings"

// dcgm-exporter 4.9.0 exports its default fields under the names DCGM 4.7 uses.
// Older exporters, and custom collector files, still export the old names, so
// the DCGM queries read both. The new name goes first.
var (
	// Ratio of time the graphics engine is active, between 0 and 1 under both names.
	dcgmGREngineActiveMetrics = []string{"DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO", "DCGM_FI_PROF_GR_ENGINE_ACTIVE"}

	// Decoder utilization. The old name is a percentage and the new one a ratio,
	// but the queries only read its labels and timestamps, never its value.
	dcgmDecoderUtilMetrics = []string{"DCGM_FI_DEV_DEC_UTIL_RATIO", "DCGM_FI_DEV_DEC_UTIL"}
)

const dcgmMetricPlaceholder = "<metric>"

// dcgmEither writes expr once for each metric name, with the name in place of
// <metric>, and joins the copies with "or". PromQL matches the two sides of "or"
// on their labels without the metric name, so when an exporter sends both names
// with the same labels, only the series of the first name is kept.
func dcgmEither(expr string, metrics []string) string {
	parts := make([]string, len(metrics))
	for i, metric := range metrics {
		parts[i] = strings.ReplaceAll(expr, dcgmMetricPlaceholder, metric)
	}
	return strings.Join(parts, " or ")
}
