package report

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jaydeeprvl/cosmoscope/internal/analyze"
	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
	"github.com/jaydeeprvl/cosmoscope/internal/gremlinx"
)

func fullBundle() *analyze.Bundle {
	auto := int32(40000)
	b := &analyze.Bundle{
		Pricing: analyze.DefaultPricing(),
		Facts: &cosmosql.ContainerFacts{
			Database: "graphdb", Container: "identity",
			PartitionKeyPaths: []string{"/id"}, PartitionKeyProperty: "id",
			AutoscaleMaxRU: &auto,
			IndexedPaths:   []string{"/*"},
			ExcludedPaths:  []string{`/"_etag"/?`},
			IndexingMode:   "Consistent",
			IndexingAutomatic: func() *bool {
				b := true
				return &b
			}(),
			CompositeIndexes: [][]cosmosql.CompositePath{
				{{Path: "/tenantId", Order: "ascending"}, {Path: "/createdAt", Order: "descending"}},
			},
		},
		Skew: &analyze.SkewReport{
			PartitionKeyPath: "/id",
			TotalDocs:        1_000_000, TotalVertices: 400_000, TotalEdges: 600_000,
			Docs:           analyze.Summarize([]float64{4000, 900, 800, 100, 50, 20}),
			EstAvgDocBytes: 780,
			HotPartitions: []analyze.PartitionStat{
				{Key: "acme", Docs: 4000, Vertices: 1500, Edges: 2500, Share: 0.4, EstBytes: 3.1e9},
			},
		},
		Topology: &analyze.TopologyReport{
			TotalVertices: 400_000, TotalEdges: 600_000, CrossEdges: 430_000, LocalEdges: 170_000,
			VertexLabels: []analyze.LabelStat{{Label: "user", Count: 300_000}},
			EdgeLabels:   []analyze.EdgeStat{{Label: "member_of", Count: 500_000, Cross: 400_000, CrossRatio: 0.8}},
		},
		Candidates: &analyze.CandidateReport{
			VertexSample: 20000, EdgeSample: 20000, ResolvedEdges: 8123,
			Current: &analyze.Candidate{Property: "id", EdgeLocality: 0.28, Score: 0.5, Cardinality: 400000, Coverage: 1},
			Candidates: []analyze.Candidate{
				{Property: "tenantId", EdgeLocality: 0.91, Score: 0.88, Cardinality: 4200, Coverage: 1},
				{Property: "region", EdgeLocality: 0.99, Score: 0.4, Cardinality: 4, Coverage: 1,
					Blocks: []string{"only 4 distinct values; too coarse to spread across ~4 physical partitions"}},
			},
		},
		Workload: &analyze.WorkloadReport{
			Workload: "example", Iterations: 5, TotalRU: 3200, MeasuredRU: 3000,
			Queries: []analyze.QueryReport{
				{Name: "user-by-id", Runs: 5, RUMean: 3.1, RUP95: 3.4, MaxFanout: 1, CallsPerDay: 100, RUPerDay: 310},
				{Name: "peers-of-user", Runs: 5, RUMean: 210, RUP95: 340, MaxFanout: 8,
					DocsScanned: 9000, ResultsReturned: 50, Selectivity: 0.0055,
					CallsPerDay: 86400, RUPerDay: 210 * 86400, LatencyP95MS: 480,
					Plan: &gremlinx.Plan{
						Gremlin: "g.V()...", TotalTime: 480,
						Steps: []gremlinx.Step{
							{Name: "GetVertices", TimeMS: 12, PercentTime: 2.5, ResultCount: 1,
								StoreOps: []gremlinx.StoreOp{{FanoutFactor: 1, Count: 1}}},
							{Name: "GetEdges", TimeMS: 440, PercentTime: 91.7, ResultCount: 50,
								StoreOps: []gremlinx.StoreOp{{FanoutFactor: 8, Count: 9000}}},
						},
					}},
				{Name: "broken", Error: "ServerError: no such property"},
			},
		},
	}
	// Indexing advice is derived by Analyze() from Facts/Candidates/Workload, so feed
	// those the raw material it needs rather than constructing IndexAdvice by hand —
	// this also exercises BuildIndexAdvice end to end.
	b.Candidates.ShadowProps = []analyze.ShadowProp{{Base: "email", Shadow: "email_lc", Count: 42}}
	b.Workload.Queries[1].Gremlin = "g.V().has('itemid', 'acme|1').hasLabel('user').out('peer')"
	b.Analyze()
	return b
}

// The renderer walks every optional section and nil-able field, so a smoke test that
// exercises a fully populated bundle is worth more than assertions on formatting.
func TestTextRendersEverySection(t *testing.T) {
	var buf bytes.Buffer
	Text(&buf, fullBundle())
	out := buf.String()

	for _, want := range []string{
		"Container", "Partition distribution", "Graph shape and edge locality",
		"Query profile", "Partition key candidates", "Indexing policy advice",
		"Findings", "Migration projection",
		"autoscale, max 40000 RU/s",
		"Indexing mode",     // new indexing-policy facts must render
		"Consistent",        // the indexing mode value itself
		"Composite indexes", // composite index count
		"covers every path", // note for an unpruned "/*" indexing policy
		"tenantId",          // the recommended key must appear
		"peers-of-user",     // the expensive query must appear
		"broken",            // a failed query must not be silently dropped
		"rejected",          // a disqualified candidate must say so
		"GetEdges",          // the plan of the worst query must be shown
		"email_lc",          // shadow property must appear in the indexing advice table
		"itemid, label",     // workload properties extracted from the Gremlin text
		"recommendedPolicy", // pointer to the JSON bundle's ready-to-apply policy
	} {
		if !strings.Contains(out, want) {
			t.Errorf("rendered report is missing %q\n---\n%s", want, out)
		}
	}
}

func TestTextHandlesEmptyBundle(t *testing.T) {
	var buf bytes.Buffer
	b := &analyze.Bundle{Pricing: analyze.DefaultPricing()}
	b.Analyze()
	Text(&buf, b) // must not panic on a bundle where every report is nil
}

func TestJSONRoundTrips(t *testing.T) {
	var buf bytes.Buffer
	if err := JSON(&buf, fullBundle()); err != nil {
		t.Fatalf("JSON: %v", err)
	}
	var back map[string]any
	if err := json.Unmarshal(buf.Bytes(), &back); err != nil {
		t.Fatalf("emitted JSON does not parse: %v", err)
	}
	for _, key := range []string{"container", "skew", "topology", "candidates", "workload", "indexAdvice", "findings", "projection"} {
		if _, ok := back[key]; !ok {
			t.Errorf("JSON output is missing the %q key", key)
		}
	}
	// Severity must serialise as a readable string, not the underlying integer.
	findings, _ := back["findings"].([]any)
	if len(findings) == 0 {
		t.Fatal("no findings in JSON output")
	}
	first, _ := findings[0].(map[string]any)
	if sev, ok := first["severity"].(string); !ok || sev == "" {
		t.Errorf("severity = %v, want a string label", first["severity"])
	}
}

// A bundle written by report.JSON must decode back into analyze.Bundle: that is what
// the offline verify command needs, and it is only possible because Severity now has an
// UnmarshalJSON matching its MarshalJSON labels.
func TestJSONDecodesBackIntoBundle(t *testing.T) {
	want := fullBundle()
	var buf bytes.Buffer
	if err := JSON(&buf, want); err != nil {
		t.Fatalf("JSON: %v", err)
	}

	var got analyze.Bundle
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatalf("decoding report.JSON output back into analyze.Bundle: %v", err)
	}

	if len(got.Findings) != len(want.Findings) {
		t.Fatalf("decoded %d findings, want %d", len(got.Findings), len(want.Findings))
	}
	for i, f := range want.Findings {
		if got.Findings[i].Severity != f.Severity {
			t.Errorf("finding %d (%s): severity decoded as %v, want %v",
				i, f.ID, got.Findings[i].Severity, f.Severity)
		}
	}
	if got.Facts == nil || got.Facts.Container != want.Facts.Container {
		t.Errorf("Facts did not round-trip: got %+v", got.Facts)
	}
	if got.Candidates == nil || len(got.Candidates.Candidates) != len(want.Candidates.Candidates) {
		t.Errorf("Candidates did not round-trip: got %+v", got.Candidates)
	}
	if got.IndexAdvice == nil {
		t.Fatal("IndexAdvice did not round-trip")
	}
	if len(got.IndexAdvice.ShadowProps) != len(want.IndexAdvice.ShadowProps) {
		t.Errorf("IndexAdvice.ShadowProps did not round-trip: got %+v, want %+v",
			got.IndexAdvice.ShadowProps, want.IndexAdvice.ShadowProps)
	}
	if len(got.IndexAdvice.Recommended) == 0 {
		t.Error("IndexAdvice.Recommended (json.RawMessage) did not round-trip")
	}
}
