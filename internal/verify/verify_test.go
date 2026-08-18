package verify

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jaydeeprvl/cosmoscope/internal/analyze"
	"github.com/jaydeeprvl/cosmoscope/internal/report"
)

func metricByName(t *testing.T, c *Comparison, name string) Metric {
	t.Helper()
	for _, m := range c.Metrics {
		if m.Name == name {
			return m
		}
	}
	t.Fatalf("no metric named %q in %+v", name, c.Metrics)
	return Metric{}
}

func TestCompareTopologyImprovement(t *testing.T) {
	before := &analyze.Bundle{Topology: &analyze.TopologyReport{TotalEdges: 100, CrossEdges: 60, LocalEdges: 40}}
	after := &analyze.Bundle{Topology: &analyze.TopologyReport{TotalEdges: 100, CrossEdges: 10, LocalEdges: 90}}

	c := Compare(before, after)
	m := metricByName(t, c, "topology: cross-partition edge ratio")
	if m.Before != 0.6 || m.After != 0.1 {
		t.Errorf("Before/After = %v/%v, want 0.6/0.1", m.Before, m.After)
	}
	if m.Delta >= 0 {
		t.Errorf("Delta = %v, want negative (ratio dropped)", m.Delta)
	}
	if !m.Improved {
		t.Error("Improved = false, want true (a lower cross-partition ratio is better)")
	}
}

func TestCompareTopologyRegression(t *testing.T) {
	before := &analyze.Bundle{Topology: &analyze.TopologyReport{TotalEdges: 100, CrossEdges: 10, LocalEdges: 90}}
	after := &analyze.Bundle{Topology: &analyze.TopologyReport{TotalEdges: 100, CrossEdges: 60, LocalEdges: 40}}

	c := Compare(before, after)
	m := metricByName(t, c, "topology: cross-partition edge ratio")
	if m.Delta <= 0 {
		t.Errorf("Delta = %v, want positive (ratio grew)", m.Delta)
	}
	if m.Improved {
		t.Error("Improved = true, want false (a higher cross-partition ratio is a regression)")
	}
}

func TestCompareSkewMetrics(t *testing.T) {
	before := &analyze.Bundle{Skew: &analyze.SkewReport{Docs: analyze.Summarize([]float64{9900, 1, 1, 1})}}
	after := &analyze.Bundle{Skew: &analyze.SkewReport{Docs: analyze.Summarize([]float64{100, 100, 100, 100})}}

	c := Compare(before, after)
	for _, name := range []string{"skew: largest partition share", "skew: gini", "skew: skew factor (max/mean)"} {
		m := metricByName(t, c, name)
		if !m.Improved {
			t.Errorf("%s: Improved = false, want true (spread got flatter)", name)
		}
		if m.Delta >= 0 {
			t.Errorf("%s: Delta = %v, want negative", name, m.Delta)
		}
	}
}

func TestCompareQueryMetricsMatchedByName(t *testing.T) {
	before := &analyze.Bundle{Workload: &analyze.WorkloadReport{Queries: []analyze.QueryReport{
		{Name: "peers-of-user", RUMean: 210, RUP95: 340, MaxFanout: 8, LatencyP95MS: 480},
	}}}
	after := &analyze.Bundle{Workload: &analyze.WorkloadReport{Queries: []analyze.QueryReport{
		{Name: "peers-of-user", RUMean: 40, RUP95: 60, MaxFanout: 1, LatencyP95MS: 90},
	}}}

	c := Compare(before, after)
	for _, tc := range []struct {
		name        string
		wantBefore  float64
		wantAfter   float64
		wantImprove bool
	}{
		{`query "peers-of-user": RU mean`, 210, 40, true},
		{`query "peers-of-user": RU p95`, 340, 60, true},
		{`query "peers-of-user": max fanout`, 8, 1, true},
		{`query "peers-of-user": latency p95 (ms)`, 480, 90, true},
	} {
		m := metricByName(t, c, tc.name)
		if m.Before != tc.wantBefore || m.After != tc.wantAfter {
			t.Errorf("%s: Before/After = %v/%v, want %v/%v", tc.name, m.Before, m.After, tc.wantBefore, tc.wantAfter)
		}
		if m.Improved != tc.wantImprove {
			t.Errorf("%s: Improved = %v, want %v", tc.name, m.Improved, tc.wantImprove)
		}
	}
}

// A query present under different names (or dropped/added between runs) must not be
// compared as if it were the same traversal — that would silently attribute one
// query's cost to another's name.
func TestCompareQueryPresentOnOnlyOneSide(t *testing.T) {
	before := &analyze.Bundle{Workload: &analyze.WorkloadReport{Queries: []analyze.QueryReport{
		{Name: "old-query", RUMean: 10},
	}}}
	after := &analyze.Bundle{Workload: &analyze.WorkloadReport{Queries: []analyze.QueryReport{
		{Name: "new-query", RUMean: 10},
	}}}

	c := Compare(before, after)
	if len(c.Metrics) != 0 {
		t.Errorf("Metrics = %+v, want none (no query name is shared)", c.Metrics)
	}
	joined := strings.Join(c.Missing, "\n")
	if !strings.Contains(joined, `"old-query": only in before`) {
		t.Errorf("Missing = %v, want it to mention old-query only in before", c.Missing)
	}
	if !strings.Contains(joined, `"new-query": only in after`) {
		t.Errorf("Missing = %v, want it to mention new-query only in after", c.Missing)
	}
}

// LatencyP95MS is "if present": a query report with no measured latency on one side
// must not produce a bogus latency metric.
func TestCompareQuerySkipsLatencyWhenAbsent(t *testing.T) {
	before := &analyze.Bundle{Workload: &analyze.WorkloadReport{Queries: []analyze.QueryReport{
		{Name: "q", RUMean: 10, LatencyP95MS: 0},
	}}}
	after := &analyze.Bundle{Workload: &analyze.WorkloadReport{Queries: []analyze.QueryReport{
		{Name: "q", RUMean: 5, LatencyP95MS: 90},
	}}}

	c := Compare(before, after)
	for _, m := range c.Metrics {
		if strings.Contains(m.Name, "latency") {
			t.Errorf("got a latency metric %+v, want none when only one side measured it", m)
		}
	}
}

func TestCompareWorkloadTotalsRequiresPricingOnBothSides(t *testing.T) {
	wl := func(rus float64) *analyze.WorkloadReport {
		return &analyze.WorkloadReport{Queries: []analyze.QueryReport{
			{Name: "q", RUMean: rus, CallsPerDay: 86400, RUPerDay: rus * 86400},
		}}
	}
	before := &analyze.Bundle{Workload: wl(10)} // zero-value Pricing: never run through Analyze()
	after := &analyze.Bundle{Workload: wl(5), Pricing: analyze.DefaultPricing()}

	c := Compare(before, after)
	for _, m := range c.Metrics {
		if strings.Contains(m.Name, "workload:") {
			t.Errorf("got workload-total metric %+v, want none when pricing is missing on one side", m)
		}
	}
}

func TestCompareWorkloadTotalsImprovement(t *testing.T) {
	wl := func(rus float64) *analyze.WorkloadReport {
		return &analyze.WorkloadReport{Queries: []analyze.QueryReport{
			{Name: "q", RUMean: rus, CallsPerDay: 86400, RUPerDay: rus * 86400},
		}}
	}
	before := &analyze.Bundle{Workload: wl(20), Pricing: analyze.DefaultPricing()}
	after := &analyze.Bundle{Workload: wl(5), Pricing: analyze.DefaultPricing()}

	c := Compare(before, after)
	rps := metricByName(t, c, "workload: projected RU/s")
	if !rps.Improved || rps.Delta >= 0 {
		t.Errorf("projected RU/s = %+v, want an improvement (lower RU/s)", rps)
	}
	usd := metricByName(t, c, "workload: projected monthly USD")
	if !usd.Improved || usd.Delta >= 0 {
		t.Errorf("projected monthly USD = %+v, want an improvement (lower cost)", usd)
	}
}

func TestCompareMissingSections(t *testing.T) {
	before := &analyze.Bundle{Topology: &analyze.TopologyReport{TotalEdges: 10, CrossEdges: 1}}
	after := &analyze.Bundle{Skew: &analyze.SkewReport{Docs: analyze.Summarize([]float64{1, 2, 3})}}

	c := Compare(before, after)
	if len(c.Metrics) != 0 {
		t.Errorf("Metrics = %+v, want none (no section is shared)", c.Metrics)
	}
	joined := strings.Join(c.Missing, "\n")
	for _, want := range []string{"topology: only in before", "skew: only in after"} {
		if !strings.Contains(joined, want) {
			t.Errorf("Missing = %v, want it to contain %q", c.Missing, want)
		}
	}
}

func TestCompareNilBundles(t *testing.T) {
	c := Compare(nil, nil)
	if len(c.Metrics) != 0 {
		t.Errorf("Metrics = %+v, want none for nil bundles", c.Metrics)
	}
	if len(c.Missing) != 2 {
		t.Errorf("Missing = %v, want two entries for two nil bundles", c.Missing)
	}
}

// A "verify" run against the same measurement twice (nothing changed) must report
// every metric as unchanged, not as regressed or improved by rounding noise.
func TestCompareBundleAgainstItselfIsAllZero(t *testing.T) {
	b := fullBundleForVerify()
	c := Compare(b, b)
	if len(c.Metrics) == 0 {
		t.Fatal("no metrics produced; the fixture bundle should exercise every comparable section")
	}
	for _, m := range c.Metrics {
		if m.Delta != 0 {
			t.Errorf("%s: Delta = %v, want 0 comparing a bundle against itself", m.Name, m.Delta)
		}
		if m.Improved {
			t.Errorf("%s: Improved = true, want false for a zero delta", m.Name)
		}
	}
}

// End-to-end: a bundle written by report.JSON and decoded back (the exact path
// `verify` uses against real analyze -json output) must Compare against itself with
// every delta at zero. This is only possible because analyze.Severity has an
// UnmarshalJSON matching what report.JSON's MarshalJSON produces.
func TestCompareRoundTripThroughReportJSON(t *testing.T) {
	want := fullBundleForVerify()

	var buf bytes.Buffer
	if err := report.JSON(&buf, want); err != nil {
		t.Fatalf("report.JSON: %v", err)
	}
	var got analyze.Bundle
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatalf("decode report.JSON output: %v", err)
	}

	c := Compare(&got, &got)
	if len(c.Metrics) == 0 {
		t.Fatal("no metrics produced from the round-tripped bundle")
	}
	for _, m := range c.Metrics {
		if m.Delta != 0 {
			t.Errorf("%s: Delta = %v, want 0 comparing the round-tripped bundle against itself", m.Name, m.Delta)
		}
	}
	if len(c.Missing) != 0 {
		t.Errorf("Missing = %v, want none — the same bundle on both sides has every section", c.Missing)
	}
}

func TestComparisonTextAndJSON(t *testing.T) {
	before := &analyze.Bundle{Topology: &analyze.TopologyReport{TotalEdges: 100, CrossEdges: 60, LocalEdges: 40}}
	after := &analyze.Bundle{Topology: &analyze.TopologyReport{TotalEdges: 100, CrossEdges: 10, LocalEdges: 90}}
	c := Compare(before, after)
	c.BeforeFile = "before.json"
	c.AfterFile = "after.json"

	var text bytes.Buffer
	c.Text(&text)
	out := text.String()
	for _, want := range []string{"before.json", "after.json", "cross-partition edge ratio", "IMPROVED"} {
		if !strings.Contains(out, want) {
			t.Errorf("Text() output missing %q\n---\n%s", want, out)
		}
	}

	var jsonBuf bytes.Buffer
	if err := c.JSON(&jsonBuf); err != nil {
		t.Fatalf("JSON: %v", err)
	}
	var back Comparison
	if err := json.Unmarshal(jsonBuf.Bytes(), &back); err != nil {
		t.Fatalf("JSON output does not parse: %v", err)
	}
	if len(back.Metrics) != len(c.Metrics) {
		t.Errorf("decoded %d metrics, want %d", len(back.Metrics), len(c.Metrics))
	}
}

// fullBundleForVerify builds a bundle exercising every section Compare knows how to
// read, deliberately not reusing report's fullBundle (an internal test helper of
// another package) so this package's tests stay self-contained.
func fullBundleForVerify() *analyze.Bundle {
	b := &analyze.Bundle{
		Pricing: analyze.DefaultPricing(),
		Topology: &analyze.TopologyReport{
			TotalEdges: 1000, CrossEdges: 400, LocalEdges: 600,
		},
		Skew: &analyze.SkewReport{
			Docs: analyze.Summarize([]float64{4000, 900, 800, 100, 50, 20}),
		},
		Workload: &analyze.WorkloadReport{
			Workload: "example",
			Queries: []analyze.QueryReport{
				{Name: "user-by-id", RUMean: 3.1, RUP95: 3.4, MaxFanout: 1, CallsPerDay: 100, RUPerDay: 310, LatencyP95MS: 12},
				{Name: "peers-of-user", RUMean: 210, RUP95: 340, MaxFanout: 8, CallsPerDay: 86400, RUPerDay: 210 * 86400, LatencyP95MS: 480},
			},
		},
	}
	return b
}
