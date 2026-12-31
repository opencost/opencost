package probe

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// CheckNodePrice requires metrics to carry exactly one metricName series, for the simulated
// node and uid, whose value is expected.
func CheckNodePrice(metrics, metricName, nodeUID string, expected float64) error {
	var series []string
	for _, line := range strings.Split(metrics, "\n") {
		if strings.HasPrefix(line, metricName+"{") {
			series = append(series, line)
		}
	}
	if len(series) != 1 || !strings.Contains(series[0], `node="`+NodeName+`"`) || !strings.Contains(series[0], `uid="`+nodeUID+`"`) {
		return fmt.Errorf("emitted %s identity mismatch", metricName)
	}
	fields := strings.Fields(series[0])
	observed, err := strconv.ParseFloat(fields[len(fields)-1], 64)
	if err != nil {
		return fmt.Errorf("emitted %s value %q is not a number", metricName, fields[len(fields)-1])
	}
	if !(math.Abs(observed-expected) < 1e-9) {
		return fmt.Errorf("emitted %s price %s differs from %s", metricName, pyFloat(observed), strconv.FormatFloat(expected, 'g', -1, 64))
	}
	return nil
}

// pyFloat formats like Python's repr so that recorded defect text keeps its shape: 0.0, not 0.
func pyFloat(f float64) string {
	text := strconv.FormatFloat(f, 'g', -1, 64)
	if !strings.ContainsAny(text, ".eIN") {
		text += ".0"
	}
	return text
}
