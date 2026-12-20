package metric_test

// ASSUMPTIONS:
// - start(t, p) and s.host.WaitHello(t, n) are defined in client_test.go.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric"
	"github.com/OpenPhase-Labs-Org/tsigma-sdk/metric/metrictest"
)

func chartTestRun(context.Context, metric.Request) (*metric.Table, error) {
	return metric.NewTable(), nil
}

func TestHelloCarriesTheReportCharts(t *testing.T) {
	ch := &metric.Chart{
		Title: "Volume", Kind: metric.ChartBar, XColumn: "bin_start", GroupColumn: "phase",
		YLabel: "Vehicles", Y2Label: "Percent",
		Series: []*metric.ChartSeries{
			{Column: "volume", Label: "Volume", Color: "#1f77b4"},
			{Column: "percent", Kind: metric.ChartLine, SecondAxis: true},
		},
	}
	p := metric.Plugin{ID: "demo", Reports: []metric.Report{{Name: "r1", Run: chartTestRun, Charts: []*metric.Chart{ch}}}}
	s := start(t, p)
	h := s.host.WaitHello(t, 1)
	got := h.GetReports()[0].GetCharts()
	if len(got) != 1 {
		t.Fatalf("charts = %v", got)
	}
	c := got[0]
	if c.GetTitle() != "Volume" || c.GetKind() != metric.ChartBar || c.GetXColumn() != "bin_start" ||
		c.GetGroupColumn() != "phase" || c.GetYLabel() != "Vehicles" || c.GetY2Label() != "Percent" || len(c.GetSeries()) != 2 {
		t.Fatalf("chart = %v", c)
	}
	s0, s1 := c.GetSeries()[0], c.GetSeries()[1]
	if s0.GetColumn() != "volume" || s0.GetLabel() != "Volume" || s0.GetColor() != "#1f77b4" ||
		s1.GetColumn() != "percent" || s1.GetKind() != metric.ChartLine || !s1.GetSecondAxis() {
		t.Fatalf("series = %v, %v", s0, s1)
	}
}

func TestRunRefusesABadChart(t *testing.T) {
	series := []*metric.ChartSeries{{Column: "v"}}
	cases := []struct {
		name  string
		chart *metric.Chart
	}{
		{"nil chart", nil},
		{"no x column", &metric.Chart{Series: series}},
		{"no series", &metric.Chart{XColumn: "x"}},
		{"nil series", &metric.Chart{XColumn: "x", Series: []*metric.ChartSeries{nil}}},
		{"unnamed series", &metric.Chart{XColumn: "x", Series: []*metric.ChartSeries{{Label: "v"}}}},
		{"bad colour", &metric.Chart{XColumn: "x", Series: []*metric.ChartSeries{{Column: "v", Color: "red"}}}},
		{"short colour", &metric.Chart{XColumn: "x", Series: []*metric.ChartSeries{{Column: "v", Color: "#fff"}}}},
		{"unknown kind", &metric.Chart{XColumn: "x", Kind: metric.ChartKind(99), Series: series}},
		{"unknown series kind", &metric.Chart{XColumn: "x", Series: []*metric.ChartSeries{{Column: "v", Kind: metric.ChartKind(-1)}}}},
	}
	for _, c := range cases {
		p := metric.Plugin{ID: "x", Reports: []metric.Report{{Name: "a", Run: chartTestRun, Charts: []*metric.Chart{c.chart}}}}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := metric.New(metric.Options{Dial: metrictest.New(t).Dial, Plugin: p}).Run(ctx)
		cancel()
		if !errors.Is(err, metric.ErrBadPlugin) {
			t.Errorf("%s: Run = %v, want ErrBadPlugin", c.name, err)
		}
	}
}

func TestChartKindsNameEveryContractKind(t *testing.T) {
	kinds := []metric.ChartKind{metric.ChartLine, metric.ChartBar, metric.ChartStackedBar, metric.ChartScatter, metric.ChartStep}
	seen := map[metric.ChartKind]bool{}
	for _, k := range kinds {
		if k == 0 || seen[k] {
			t.Fatalf("kind %v is zero or repeated", k)
		}
		seen[k] = true
	}
}
