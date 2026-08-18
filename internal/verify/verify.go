// Package verify compares two analyze.Bundle snapshots — typically a baseline taken
// before a migration and a second run taken after, against the same workload — and
// reports what actually moved. It is entirely offline: it never talks to Cosmos, only
// to the JSON bundles report.JSON already knows how to write and read back (see
// analyze.Severity's UnmarshalJSON, which is what makes that round trip possible).
//
// The projection in analyze.Bundle.Projection is an estimate stated up front as such;
// verify is how that estimate gets checked against a measurement once the migration
// has actually happened.
package verify

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"text/tabwriter"

	"github.com/jaydeeprvl/cosmoscope/internal/analyze"
)

// Metric is one measurement compared between a before and after bundle. Delta is
// After - Before; Improved is direction-aware — for most metrics here (RU, skew,
// fan-out, cost) a lower After is an improvement, but the helper that builds a Metric
// takes the direction explicitly so a future higher-is-better metric (edge locality,
// say) can be added without inverting the sign convention.
type Metric struct {
	Name     string  `json:"name"`
	Before   float64 `json:"before"`
	After    float64 `json:"after"`
	Delta    float64 `json:"delta"`
	Improved bool    `json:"improved"`
}

// Comparison is the result of Compare: every metric both bundles could support, plus a
// record of what could not be compared because a section (or a named query) was
// present in only one of the two.
type Comparison struct {
	BeforeFile string   `json:"beforeFile,omitempty"`
	AfterFile  string   `json:"afterFile,omitempty"`
	Metrics    []Metric `json:"metrics"`
	// Missing names a section or per-query metric that could not be compared because
	// its source was present in only one bundle — reported rather than silently
	// dropped, so a verify run against mismatched bundles fails loudly instead of
	// quietly producing a shorter-than-expected "all improved" comparison.
	Missing []string `json:"missing,omitempty"`
}

// floatEpsilon is the relative tolerance addMetric treats two values as equal within.
// Re-deriving the "same" value through two independently compiled call sites (as
// happens comparing a bundle against itself, which report.JSON's round trip does in
// this package's own tests) can differ by a few ULP on architectures that fuse chained
// floating-point multiplications differently per call site — observed here in
// PricingModel.MonthlyUSD, which chains several multiplications. Real RU and cost
// deltas this command cares about are many orders of magnitude larger than this
// epsilon, so snapping sub-epsilon differences to zero only removes noise.
const floatEpsilon = 1e-9

func floatEqual(a, b float64) bool {
	diff := math.Abs(a - b)
	if diff == 0 {
		return true
	}
	return diff <= floatEpsilon*math.Max(math.Abs(a), math.Abs(b))
}

// addMetric appends one comparison. lowerBetter selects the direction: true for RU,
// skew, fan-out and cost figures (the default shape of everything this command
// compares today); false for a metric where a larger After is the improvement.
// Equal (within floatEpsilon) values are neither improved nor regressed, and their
// Delta is reported as exactly zero rather than floating-point noise.
func addMetric(metrics *[]Metric, name string, before, after float64, lowerBetter bool) {
	m := Metric{Name: name, Before: before, After: after, Delta: after - before}
	switch {
	case floatEqual(before, after):
		m.Delta = 0
		m.Improved = false
	case lowerBetter:
		m.Improved = after < before
	default:
		m.Improved = after > before
	}
	*metrics = append(*metrics, m)
}

// Compare measures what changed between a before and after analysis bundle. A metric
// is only produced when the section (or, for per-query metrics, the named query) it
// comes from is present in both bundles; otherwise it is named in Missing instead.
func Compare(before, after *analyze.Bundle) *Comparison {
	c := &Comparison{}
	if before == nil || after == nil {
		if before == nil {
			c.Missing = append(c.Missing, "before: bundle is nil")
		}
		if after == nil {
			c.Missing = append(c.Missing, "after: bundle is nil")
		}
		return c
	}

	switch {
	case before.Topology != nil && after.Topology != nil:
		addMetric(&c.Metrics, "topology: cross-partition edge ratio",
			before.Topology.CrossPartitionRatio(), after.Topology.CrossPartitionRatio(), true)
	case before.Topology != nil:
		c.Missing = append(c.Missing, "topology: only in before")
	case after.Topology != nil:
		c.Missing = append(c.Missing, "topology: only in after")
	}

	switch {
	case before.Skew != nil && after.Skew != nil:
		addMetric(&c.Metrics, "skew: largest partition share", before.Skew.Docs.TopShare, after.Skew.Docs.TopShare, true)
		addMetric(&c.Metrics, "skew: gini", before.Skew.Docs.Gini, after.Skew.Docs.Gini, true)
		addMetric(&c.Metrics, "skew: skew factor (max/mean)", before.Skew.Docs.SkewFactor, after.Skew.Docs.SkewFactor, true)
	case before.Skew != nil:
		c.Missing = append(c.Missing, "skew: only in before")
	case after.Skew != nil:
		c.Missing = append(c.Missing, "skew: only in after")
	}

	switch {
	case before.Workload != nil && after.Workload != nil:
		compareQueries(c, before.Workload, after.Workload)
		compareWorkloadTotals(c, before, after)
	case before.Workload != nil:
		c.Missing = append(c.Missing, "workload: only in before")
	case after.Workload != nil:
		c.Missing = append(c.Missing, "workload: only in after")
	}

	return c
}

// compareQueries matches queries by Name across the two workload reports. A query
// present in only one report is recorded in Missing rather than compared.
func compareQueries(c *Comparison, before, after *analyze.WorkloadReport) {
	beforeByName := make(map[string]analyze.QueryReport, len(before.Queries))
	for _, q := range before.Queries {
		beforeByName[q.Name] = q
	}
	afterByName := make(map[string]analyze.QueryReport, len(after.Queries))
	for _, q := range after.Queries {
		afterByName[q.Name] = q
	}

	names := make([]string, 0, len(beforeByName))
	for n := range beforeByName {
		names = append(names, n)
	}
	sort.Strings(names)

	for _, name := range names {
		b := beforeByName[name]
		a, ok := afterByName[name]
		if !ok {
			c.Missing = append(c.Missing, fmt.Sprintf("query %q: only in before", name))
			continue
		}
		addMetric(&c.Metrics, fmt.Sprintf("query %q: RU mean", name), b.RUMean, a.RUMean, true)
		addMetric(&c.Metrics, fmt.Sprintf("query %q: RU p95", name), b.RUP95, a.RUP95, true)
		addMetric(&c.Metrics, fmt.Sprintf("query %q: max fanout", name), b.MaxFanout, a.MaxFanout, true)
		if b.LatencyP95MS > 0 && a.LatencyP95MS > 0 {
			addMetric(&c.Metrics, fmt.Sprintf("query %q: latency p95 (ms)", name), b.LatencyP95MS, a.LatencyP95MS, true)
		}
	}

	afterNames := make([]string, 0, len(afterByName))
	for n := range afterByName {
		afterNames = append(afterNames, n)
	}
	sort.Strings(afterNames)
	for _, name := range afterNames {
		if _, ok := beforeByName[name]; !ok {
			c.Missing = append(c.Missing, fmt.Sprintf("query %q: only in after", name))
		}
	}
}

// compareWorkloadTotals adds the workload-wide RU/s and monthly-cost metrics, which
// depend on both bundles carrying a usable pricing model (a zero-value PricingModel —
// HoursPerMonth unset — means the bundle was never run through Bundle.Analyze() /
// DefaultPricing, so there is nothing meaningful to convert RU into dollars with) and
// at least one side projecting a nonzero RU/s from declared call volumes.
func compareWorkloadTotals(c *Comparison, before, after *analyze.Bundle) {
	if before.Pricing.HoursPerMonth <= 0 || after.Pricing.HoursPerMonth <= 0 {
		return
	}
	beforeRPS := before.Workload.ProjectedRUPerSecond()
	afterRPS := after.Workload.ProjectedRUPerSecond()
	if beforeRPS == 0 && afterRPS == 0 {
		return
	}
	addMetric(&c.Metrics, "workload: projected RU/s", beforeRPS, afterRPS, true)
	addMetric(&c.Metrics, "workload: projected monthly USD",
		before.Pricing.MonthlyUSD(beforeRPS), after.Pricing.MonthlyUSD(afterRPS), true)
}

// Text writes a human-readable comparison.
func (c *Comparison) Text(w io.Writer) {
	t := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintf(t, "Before-vs-after comparison\n")
	if c.BeforeFile != "" {
		fmt.Fprintf(t, "Before\t%s\n", c.BeforeFile)
	}
	if c.AfterFile != "" {
		fmt.Fprintf(t, "After\t%s\n", c.AfterFile)
	}
	t.Flush()

	fmt.Fprintf(w, "\nMetrics\n")
	t = tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintf(t, "  METRIC\tBEFORE\tAFTER\tDELTA\tRESULT\n")
	for _, m := range c.Metrics {
		result := "—"
		if m.Delta != 0 {
			if m.Improved {
				result = "IMPROVED"
			} else {
				result = "REGRESSED"
			}
		}
		fmt.Fprintf(t, "  %s\t%s\t%s\t%s\t%s\n",
			m.Name, formatMetricValue(m.Before), formatMetricValue(m.After), formatMetricValue(m.Delta), result)
	}
	t.Flush()

	if len(c.Missing) > 0 {
		fmt.Fprintf(w, "\nNot compared (present in only one bundle):\n")
		for _, m := range c.Missing {
			fmt.Fprintf(w, "  - %s\n", m)
		}
	}
}

// JSON writes the comparison as JSON.
func (c *Comparison) JSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(c)
}

// formatMetricValue keeps numbers readable in the text report the same way
// report.evidenceValue does for finding evidence; the two packages cannot share the
// helper without report importing verify (or vice versa) for a few lines of float
// formatting, so the small heuristic is duplicated deliberately rather than factored
// into a third package.
func formatMetricValue(f float64) string {
	switch {
	case f == math.Trunc(f) && math.Abs(f) < 1e15:
		return strconv.FormatFloat(f, 'f', -1, 64)
	case math.Abs(f) < 1:
		return strconv.FormatFloat(f, 'f', 4, 64)
	default:
		return strconv.FormatFloat(f, 'f', 2, 64)
	}
}
