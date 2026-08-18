// Package report renders an analysis bundle for a terminal or for a machine.
package report

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"unicode/utf8"

	"github.com/jaydeeprvl/cosmoscope/internal/analyze"
	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
)

// JSON writes the full bundle, which is the form to feed into dashboards or to diff
// between runs.
func JSON(w io.Writer, b *analyze.Bundle) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(b)
}

// Text writes a human-readable summary.
func Text(w io.Writer, b *analyze.Bundle) {
	if b.Facts != nil {
		container(w, b.Facts)
	}
	if b.Skew != nil {
		skew(w, b.Skew)
	}
	if b.Topology != nil {
		topology(w, b.Topology)
	}
	if b.Workload != nil {
		workload(w, b.Workload)
	}
	if b.Candidates != nil {
		candidates(w, b.Candidates)
	}
	if b.IndexAdvice != nil {
		indexAdvice(w, b.IndexAdvice)
	}
	if len(b.Findings) > 0 {
		findings(w, b.Findings)
	}
	if b.Projection != nil {
		projection(w, b.Projection)
	}
}

func section(w io.Writer, title string) {
	// Underline by rune count, not byte count, so titles containing an em dash line up.
	fmt.Fprintf(w, "\n%s\n%s\n", title, strings.Repeat("─", utf8.RuneCountInString(title)))
}

// evidenceValue keeps numeric evidence readable; raw float64 formatting turns a ratio
// into sixteen significant digits and buries the finding it belongs to.
func evidenceValue(v any) string {
	f, ok := v.(float64)
	if !ok {
		return fmt.Sprint(v)
	}
	switch {
	case f == math.Trunc(f) && math.Abs(f) < 1e15:
		return strconv.FormatFloat(f, 'f', -1, 64)
	case math.Abs(f) < 1:
		return strconv.FormatFloat(f, 'f', 4, 64)
	default:
		return strconv.FormatFloat(f, 'f', 2, 64)
	}
}

func tw(w io.Writer) *tabwriter.Writer {
	return tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
}

func container(w io.Writer, f *cosmosql.ContainerFacts) {
	section(w, "Container")
	t := tw(w)
	fmt.Fprintf(t, "Database / graph\t%s / %s\n", f.Database, f.Container)
	fmt.Fprintf(t, "Partition key\t%s\n", strings.Join(f.PartitionKeyPaths, ", "))
	if f.Hierarchical {
		fmt.Fprintf(t, "\thierarchical (subpartitioned)\n")
	}
	switch {
	case f.AutoscaleMaxRU != nil:
		fmt.Fprintf(t, "Throughput\tautoscale, max %d RU/s\n", *f.AutoscaleMaxRU)
	case f.ManualThroughputRU != nil:
		fmt.Fprintf(t, "Throughput\tmanual, %d RU/s\n", *f.ManualThroughputRU)
	default:
		fmt.Fprintf(t, "Throughput\tnot readable at container level (likely shared on the database)\n")
	}
	if len(f.ExcludedPaths) > 0 {
		fmt.Fprintf(t, "Excluded index paths\t%s\n", strings.Join(f.ExcludedPaths, ", "))
	}
	if f.IndexingMode != "" {
		mode := f.IndexingMode
		if f.IndexingAutomatic != nil && !*f.IndexingAutomatic {
			mode += ", manual"
		}
		fmt.Fprintf(t, "Indexing mode\t%s\n", mode)
	}
	if n := len(f.CompositeIndexes); n > 0 {
		fmt.Fprintf(t, "Composite indexes\t%d\n", n)
	}
	if indexesEverything(f) {
		fmt.Fprintf(t, "\tindexing policy covers every path (/*); consider excluding large or unqueried properties to cut write RU\n")
	}
	t.Flush()
}

// indexesEverything reports whether the indexing policy is the Cosmos default: include
// everything ("/*") with nothing, or almost nothing, carved out. That default is the
// common source of avoidable write RU on write-heavy containers.
func indexesEverything(f *cosmosql.ContainerFacts) bool {
	includesAll := false
	for _, p := range f.IndexedPaths {
		if p == "/*" {
			includesAll = true
			break
		}
	}
	return includesAll && len(f.ExcludedPaths) <= 1
}

func skew(w io.Writer, s *analyze.SkewReport) {
	section(w, "Partition distribution")
	t := tw(w)
	fmt.Fprintf(t, "Partition key\t%s\n", s.PartitionKeyPath)
	fmt.Fprintf(t, "Logical partitions\t%d\n", s.Docs.Keys)
	fmt.Fprintf(t, "Documents\t%.0f (%.0f vertices, %.0f edges)\n", s.TotalDocs, s.TotalVertices, s.TotalEdges)
	fmt.Fprintf(t, "Docs per partition\tmean %.0f · p50 %.0f · p95 %.0f · max %.0f\n",
		s.Docs.Mean, s.Docs.P50, s.Docs.P95, s.Docs.Max)
	fmt.Fprintf(t, "Skew factor (max/mean)\t%.1fx\n", s.Docs.SkewFactor)
	fmt.Fprintf(t, "Gini\t%.3f  (0 = even, 1 = all in one partition)\n", s.Docs.Gini)
	fmt.Fprintf(t, "Largest partition share\t%.2f%%\n", s.Docs.TopShare*100)
	if s.EstAvgDocBytes > 0 {
		fmt.Fprintf(t, "Mean document size\t%.0f bytes (sampled)\n", s.EstAvgDocBytes)
	}
	if s.Truncated {
		fmt.Fprintf(t, "NOTE\tpartition scan hit its limit; statistics cover only the partitions read\n")
	}
	fmt.Fprintf(t, "Scan cost\t%.1f RU\n", s.ScanChargeRU)
	t.Flush()

	if len(s.HotPartitions) > 0 {
		fmt.Fprintf(w, "\nHottest logical partitions\n")
		t = tw(w)
		fmt.Fprintf(t, "  KEY\tDOCS\tVERTICES\tEDGES\tSHARE\tEST SIZE\n")
		for i, p := range s.HotPartitions {
			if i >= 10 {
				break
			}
			size := "—"
			if p.EstBytes > 0 {
				size = humanBytes(p.EstBytes)
				if p.EstBytes > analyze.LogicalPartitionLimitBytes/2 {
					size += " ⚠"
				}
			}
			fmt.Fprintf(t, "  %s\t%.0f\t%.0f\t%.0f\t%.2f%%\t%s\n",
				truncate(p.Key, 44), p.Docs, p.Vertices, p.Edges, p.Share*100, size)
		}
		t.Flush()
	}
}

func topology(w io.Writer, tp *analyze.TopologyReport) {
	section(w, "Graph shape and edge locality")
	t := tw(w)
	fmt.Fprintf(t, "Vertices\t%.0f across %d labels\n", tp.TotalVertices, len(tp.VertexLabels))
	fmt.Fprintf(t, "Edges\t%.0f across %d labels\n", tp.TotalEdges, len(tp.EdgeLabels))
	fmt.Fprintf(t, "Partition-local edges\t%.0f (%.1f%%)\n", tp.LocalEdges,
		pct(tp.LocalEdges, tp.TotalEdges))
	fmt.Fprintf(t, "Cross-partition edges\t%.0f (%.1f%%)  ← every traversal over these fans out\n",
		tp.CrossEdges, tp.CrossPartitionRatio()*100)
	fmt.Fprintf(t, "Scan cost\t%.1f RU\n", tp.ScanChargeRU)
	t.Flush()

	if len(tp.EdgeLabels) > 0 {
		fmt.Fprintf(w, "\nEdge labels by cross-partition volume\n")
		t = tw(w)
		fmt.Fprintf(t, "  LABEL\tEDGES\tCROSS\tCROSS %%\n")
		for i, e := range tp.EdgeLabels {
			if i >= 12 {
				break
			}
			fmt.Fprintf(t, "  %s\t%.0f\t%.0f\t%.1f%%\n", e.Label, e.Count, e.Cross, e.CrossRatio*100)
		}
		t.Flush()
	}
}

func workload(w io.Writer, wr *analyze.WorkloadReport) {
	section(w, fmt.Sprintf("Query profile — %s", wr.Workload))
	t := tw(w)
	fmt.Fprintf(t, "  QUERY\tRU MEAN\tRU P95\tFANOUT\tSCANNED\tRETURNED\tP95 ms\n")
	for _, q := range wr.Queries {
		fanout := fmt.Sprintf("%.0f", q.MaxFanout)
		if q.MaxFanout > 1 {
			fanout += " ⚠"
		}
		if q.Error != "" {
			fmt.Fprintf(t, "  %s\tFAILED\t\t\t\t\t\n", q.Name)
			continue
		}
		fmt.Fprintf(t, "  %s\t%.1f\t%.1f\t%s\t%.0f\t%.0f\t%.0f\n",
			q.Name, q.RUMean, q.RUP95, fanout, q.DocsScanned, q.ResultsReturned, q.LatencyP95MS)
	}
	t.Flush()
	fmt.Fprintf(w, "\n  Total measured cost: %.1f RU over %d iterations per query\n",
		wr.TotalRU, wr.Iterations)
	if rps := wr.ProjectedRUPerSecond(); rps > 0 {
		fmt.Fprintf(w, "  Implied steady state: %.0f RU/s from declared call volumes\n", rps)
	}

	for _, q := range wr.Queries {
		if q.Error != "" {
			fmt.Fprintf(w, "\n  %s failed: %s\n", q.Name, q.Error)
		}
	}

	// Show the plan for the single worst offender, since that is where a reader will
	// want to look next.
	worst := worstQuery(wr)
	if worst != nil && worst.Plan != nil && worst.MaxFanout > 1 {
		fmt.Fprintf(w, "\n  Plan for %q (widest fan-out)\n", worst.Name)
		t = tw(w)
		fmt.Fprintf(t, "    STEP\tTIME ms\t%% TIME\tRESULTS\tFANOUT\tREADS\n")
		for _, s := range worst.Plan.Steps {
			var reads float64
			for _, op := range s.StoreOps {
				reads += op.Count
			}
			fmt.Fprintf(t, "    %s\t%.1f\t%.0f%%\t%.0f\t%.0f\t%.0f\n",
				s.Name, s.TimeMS, s.PercentTime, s.ResultCount, s.Fanout(), reads)
		}
		t.Flush()
	}
}

func worstQuery(wr *analyze.WorkloadReport) *analyze.QueryReport {
	var worst *analyze.QueryReport
	for i := range wr.Queries {
		q := &wr.Queries[i]
		if q.Error != "" {
			continue
		}
		if worst == nil || q.MaxFanout > worst.MaxFanout {
			worst = q
		}
	}
	return worst
}

func candidates(w io.Writer, c *analyze.CandidateReport) {
	section(w, "Partition key candidates")
	fmt.Fprintf(w, "Sampled %d vertices and %d edges; %d edges had both endpoints in the sample.\n",
		c.VertexSample, c.EdgeSample, c.ResolvedEdges)
	if c.ResolvedEdges < 100 {
		fmt.Fprintf(w, "⚠ Few edges resolved — raise --vertex-sample for a trustworthy locality figure.\n")
	}
	fmt.Fprintf(w, "Scan cost %.1f RU.\n\n", c.ScanChargeRU)

	t := tw(w)
	fmt.Fprintf(t, "  PROPERTY\tSCORE\tEDGE LOCALITY\tCARDINALITY\tCOVERAGE\tTOP SHARE\tEVENNESS\tVERDICT\n")
	if c.Current != nil {
		row(t, *c.Current, "current")
	}
	for i, cand := range c.Candidates {
		if i >= 12 {
			break
		}
		verdict := "viable"
		if !cand.Viable() {
			verdict = "rejected"
		}
		row(t, cand, verdict)
	}
	t.Flush()

	for _, cand := range c.Candidates {
		if cand.Viable() || len(cand.Blocks) == 0 {
			continue
		}
		fmt.Fprintf(w, "\n  %s rejected:\n", cand.Property)
		for _, blk := range cand.Blocks {
			fmt.Fprintf(w, "    - %s\n", blk)
		}
	}
}

func row(t io.Writer, c analyze.Candidate, verdict string) {
	name := c.Property
	if c.Derived {
		name += " (derived)"
	}
	fmt.Fprintf(t, "  %s\t%.3f\t%.1f%%\t%d\t%.1f%%\t%.1f%%\t%.2f\t%s\n",
		truncate(name, 38), c.Score, c.EdgeLocality*100, c.Cardinality,
		c.Coverage*100, c.Values.TopShare*100, c.Values.Evenness(), verdict)
}

func indexAdvice(w io.Writer, a *analyze.IndexAdvice) {
	section(w, "Indexing policy advice")
	t := tw(w)
	fmt.Fprintf(t, "Mode\t%s\n", a.Mode)
	t.Flush()
	if a.IndexesEverything {
		fmt.Fprintf(w, "⚠ Indexing policy covers every path (/*); write RU is paying for properties nobody queries.\n")
	}

	if len(a.ShadowProps) > 0 {
		fmt.Fprintf(w, "\nShadow lowercase properties\n")
		t = tw(w)
		fmt.Fprintf(t, "  BASE\tSHADOW\tCOUNT\n")
		shown := len(a.ShadowProps)
		if shown > 10 {
			shown = 10
		}
		for i := 0; i < shown; i++ {
			sp := a.ShadowProps[i]
			fmt.Fprintf(t, "  %s\t%s\t%d\n", sp.Base, sp.Shadow, sp.Count)
		}
		t.Flush()
		if n := len(a.ShadowProps) - shown; n > 0 {
			fmt.Fprintf(w, "  … and %d more\n", n)
		}
	}

	if len(a.WorkloadProps) > 0 {
		fmt.Fprintf(w, "\nProperties referenced by has()/values()/hasLabel() in the workload: %s\n",
			strings.Join(a.WorkloadProps, ", "))
	}

	if len(a.Recommended) > 0 {
		fmt.Fprintf(w, "\nA ready-to-apply recommended indexing policy is available in the JSON bundle under indexAdvice.recommendedPolicy.\n")
	}
}

func findings(w io.Writer, fs []analyze.Finding) {
	section(w, "Findings")
	for _, f := range fs {
		fmt.Fprintf(w, "\n[%s] %s\n", f.Severity, f.Title)
		for _, line := range wrap(f.Detail, 92) {
			fmt.Fprintf(w, "  %s\n", line)
		}
		if f.Action != "" {
			fmt.Fprintf(w, "  → ")
			for i, line := range wrap(f.Action, 90) {
				if i == 0 {
					fmt.Fprintf(w, "%s\n", line)
				} else {
					fmt.Fprintf(w, "    %s\n", line)
				}
			}
		}
		if len(f.Evidence) > 0 {
			keys := make([]string, 0, len(f.Evidence))
			for k := range f.Evidence {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			var parts []string
			for _, k := range keys {
				parts = append(parts, fmt.Sprintf("%s=%s", k, evidenceValue(f.Evidence[k])))
			}
			for _, line := range wrap(strings.Join(parts, "  "), 90) {
				fmt.Fprintf(w, "    %s\n", line)
			}
		}
	}
}

func projection(w io.Writer, p *analyze.Projection) {
	section(w, "Migration projection")
	t := tw(w)
	fmt.Fprintf(t, "Candidate key\t%s\n", p.CandidateKey)
	fmt.Fprintf(t, "Edge locality\t%.1f%% → %.1f%%\n",
		p.CurrentEdgeLocality*100, p.CandidateEdgeLocality*100)
	fmt.Fprintf(t, "Cross-partition edges removed\t%.1f%%\n", p.LocalityGain*100)
	fmt.Fprintf(t, "Measured workload cost\t%.1f RU → %.1f RU projected\n", p.MeasuredRU, p.ProjectedRU)
	fmt.Fprintf(t, "RU reduction\t%.1f%%\n", p.RUReduction*100)
	if p.CurrentMonthlyUSD > 0 {
		fmt.Fprintf(t, "Monthly cost\t$%.0f → $%.0f  (saving $%.0f)\n",
			p.CurrentMonthlyUSD, p.ProjectedMonthlyUSD, p.MonthlySavingsUSD)
	}
	t.Flush()
	fmt.Fprintf(w, "\nThis is an estimate. It assumes:\n")
	for _, c := range p.Caveats {
		fmt.Fprintf(w, "  - %s\n", c)
	}
}

func pct(a, b float64) float64 {
	if b == 0 {
		return 0
	}
	return a / b * 100
}

func humanBytes(b float64) string {
	units := []string{"B", "KB", "MB", "GB", "TB"}
	i := 0
	for b >= 1024 && i < len(units)-1 {
		b /= 1024
		i++
	}
	return fmt.Sprintf("%.1f %s", b, units[i])
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}

// wrap breaks text on word boundaries so findings stay readable in a terminal.
func wrap(s string, width int) []string {
	words := strings.Fields(s)
	if len(words) == 0 {
		return nil
	}
	var lines []string
	cur := words[0]
	for _, word := range words[1:] {
		if len(cur)+1+len(word) > width {
			lines = append(lines, cur)
			cur = word
			continue
		}
		cur += " " + word
	}
	return append(lines, cur)
}
