package metric

import (
	"fmt"
	"strings"

	metricv1 "github.com/OpenPhase-Labs-Org/tsigma-contract/gen/go/tsigma/metric/v1"
)

// Chart, ChartSeries and ChartKind are the Contract's: how a host draws a
// report's result (Contract ADR-0030).
type (
	Chart       = metricv1.Chart
	ChartSeries = metricv1.ChartSeries
	ChartKind   = metricv1.ChartKind
)

// The chart kinds.
const (
	ChartLine       = metricv1.ChartKind_CHART_KIND_LINE
	ChartBar        = metricv1.ChartKind_CHART_KIND_BAR
	ChartStackedBar = metricv1.ChartKind_CHART_KIND_STACKED_BAR
	ChartScatter    = metricv1.ChartKind_CHART_KIND_SCATTER
	ChartStep       = metricv1.ChartKind_CHART_KIND_STEP
)

// checkCharts reports the first chart of r a host could not draw: a nil
// chart or series, no x column, no series, an unnamed series, an unknown kind
// or a colour that is not "#rrggbb". The error wraps ErrBadPlugin.
func checkCharts(r Report) error {
	for i, c := range r.Charts {
		if c == nil || c.GetXColumn() == "" || len(c.GetSeries()) == 0 || !knownChartKind(c.GetKind()) {
			return fmt.Errorf("%w: report %q chart %d needs an x column, a series and a known kind", ErrBadPlugin, r.Name, i)
		}
		for j, s := range c.GetSeries() {
			if s == nil || s.GetColumn() == "" || !knownChartKind(s.GetKind()) || !chartColour(s.GetColor()) {
				return fmt.Errorf("%w: report %q chart %d series %d needs a column, a known kind and a #rrggbb colour or none", ErrBadPlugin, r.Name, i, j)
			}
		}
	}
	return nil
}

// knownChartKind reports whether k is UNSPECIFIED or a kind the Contract
// names.
func knownChartKind(k ChartKind) bool {
	_, ok := metricv1.ChartKind_name[int32(k)]
	return ok
}

// chartColour reports whether s is empty or "#rrggbb".
func chartColour(s string) bool {
	if s == "" {
		return true
	}
	if len(s) != 7 || s[0] != '#' {
		return false
	}
	for _, r := range s[1:] {
		if !strings.ContainsRune("0123456789abcdefABCDEF", r) {
			return false
		}
	}
	return true
}
