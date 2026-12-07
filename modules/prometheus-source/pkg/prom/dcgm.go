package prom

import (
	"fmt"
	"strings"
)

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
// with the same labels, only the series of the first name is kept. It is meant
// for the decoder queries, which only read labels and timestamps; the GR engine
// usage queries use dcgmAvgOverTime and dcgmMaxOverTime, which keep the samples
// of both names.
func dcgmEither(expr string, metrics []string) string {
	parts := make([]string, len(metrics))
	for i, metric := range metrics {
		parts[i] = strings.ReplaceAll(expr, dcgmMetricPlaceholder, metric)
	}
	return strings.Join(parts, " or ")
}

// dcgmAvgOverTime averages the samples of both GR engine metric names over
// window. It adds up the samples and the sample counts of the two names before
// dividing, so when the exporter switches from the old name to the new one inside
// the window and the other labels stay the same, the average covers the samples
// of both names, not only those under the new name. With only one name present
// it gives the same result as avg_over_time.
func dcgmAvgOverTime(labels, window string) string {
	return fmt.Sprintf("%s / %s", dcgmSum("sum_over_time", labels, window), dcgmSum("count_over_time", labels, window))
}

// dcgmMaxOverTime takes the highest sample of both GR engine metric names over
// window, so a peak recorded under the old name is kept after the exporter
// switches to the new one with the other labels unchanged.
func dcgmMaxOverTime(labels, window string) string {
	newMax, oldMax := dcgmRanges("max_over_time", labels, window)
	return fmt.Sprintf("(%s >= %s or %s or %s)", newMax, oldMax, oldMax, newMax)
}

// dcgmSum applies fn to both GR engine metric names and adds the results where
// both names have data. Where only one does, it keeps that one.
func dcgmSum(fn, labels, window string) string {
	newPart, oldPart := dcgmRanges(fn, labels, window)
	return fmt.Sprintf("(%s + %s or %s or %s)", newPart, oldPart, newPart, oldPart)
}

// dcgmRanges applies the range function fn to the new and the old GR engine
// metric names.
func dcgmRanges(fn, labels, window string) (string, string) {
	newName, oldName := dcgmGREngineActiveMetrics[0], dcgmGREngineActiveMetrics[1]
	return fmt.Sprintf("%s(%s%s[%s])", fn, newName, labels, window), fmt.Sprintf("%s(%s%s[%s])", fn, oldName, labels, window)
}
