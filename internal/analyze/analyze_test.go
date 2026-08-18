package analyze

import (
	"math"
	"testing"

	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
)

func approx(t *testing.T, name string, got, want, tol float64) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Errorf("%s = %v, want ~%v", name, got, want)
	}
}

func TestSummarizeEvenDistribution(t *testing.T) {
	d := Summarize([]float64{100, 100, 100, 100})

	approx(t, "Mean", d.Mean, 100, 0.001)
	approx(t, "SkewFactor", d.SkewFactor, 1, 0.001)
	approx(t, "Gini", d.Gini, 0, 0.001)
	approx(t, "Evenness", d.Evenness(), 1, 0.001)
	approx(t, "TopShare", d.TopShare, 0.25, 0.001)
}

// The case the tool exists to catch: one logical partition holding most of the graph.
func TestSummarizeHotPartition(t *testing.T) {
	counts := make([]float64, 100)
	for i := range counts {
		counts[i] = 1
	}
	counts[0] = 9900 // one key holds 99% of the documents

	d := Summarize(counts)
	if d.SkewFactor < 50 {
		t.Errorf("SkewFactor = %v, want a large value for a 99%% hot partition", d.SkewFactor)
	}
	approx(t, "TopShare", d.TopShare, 0.99, 0.001)
	if d.Gini < 0.9 {
		t.Errorf("Gini = %v, want > 0.9 for near-total concentration", d.Gini)
	}
	approx(t, "P50", d.P50, 1, 0.001)
}

func TestSummarizeEmpty(t *testing.T) {
	d := Summarize(nil)
	if d.Keys != 0 || d.Total != 0 || d.Gini != 0 {
		t.Errorf("Summarize(nil) = %+v, want a zero distribution", d)
	}
}

func TestSQLAccessor(t *testing.T) {
	cases := map[string]string{
		"tenantId":      `c["tenantId"]`,
		"meta.tenantId": `c["meta"]["tenantId"]`,
		"order":         `c["order"]`, // a SQL keyword; bracket form must protect it
	}
	for in, want := range cases {
		if got := SQLAccessor(in); got != want {
			t.Errorf("SQLAccessor(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCompositeValue(t *testing.T) {
	vals := map[string]string{"tenantId": "acme", "region": "emea"}

	if v, ok := compositeValue("tenantId", vals); !ok || v != "acme" {
		t.Errorf("compositeValue(tenantId) = %q/%v, want acme/true", v, ok)
	}
	if v, ok := compositeValue("tenantId+region", vals); !ok || v != "acme|emea" {
		t.Errorf("compositeValue(pair) = %q/%v, want acme|emea/true", v, ok)
	}
	if _, ok := compositeValue("tenantId+missing", vals); ok {
		t.Error("a composite with a missing component reported ok")
	}
	if _, ok := compositeValue("tenantId", nil); ok {
		t.Error("compositeValue on a nil vertex reported ok")
	}
}

// scoreCandidate is the core judgement of the tool, so exercise it against a key that
// is obviously good and one that is obviously unusable.
func TestScoreCandidate(t *testing.T) {
	opt := DefaultCandidateOptions()

	// 1000 vertices spread over 200 tenants, each tenant's vertices linked to each
	// other only: tenantId is a perfect key, and "constant" is a hot-partition trap.
	props := map[string]map[string]string{}
	var edges []edgeRow
	for tenant := 0; tenant < 200; tenant++ {
		ids := make([]string, 0, 5)
		for i := 0; i < 5; i++ {
			id := string(rune('a'+tenant%26)) + string(rune('0'+i)) + "-" + itoa(tenant)
			props[id] = map[string]string{
				"tenantId": "t" + itoa(tenant),
				"constant": "same-for-everything",
			}
			ids = append(ids, id)
		}
		for i := 1; i < len(ids); i++ {
			edges = append(edges, edgeRow{Src: ids[0], Sink: ids[i]})
		}
	}

	good := scoreCandidate("tenantId", props, edges, nil, len(props), opt, 4)
	if !good.Viable() {
		t.Errorf("tenantId rejected: %v", good.Blocks)
	}
	approx(t, "tenantId EdgeLocality", good.EdgeLocality, 1.0, 0.001)
	approx(t, "tenantId Coverage", good.Coverage, 1.0, 0.001)
	if good.Cardinality != 200 {
		t.Errorf("tenantId Cardinality = %d, want 200", good.Cardinality)
	}

	bad := scoreCandidate("constant", props, edges, nil, len(props), opt, 4)
	if bad.Viable() {
		t.Error("a single-valued property was accepted as a partition key")
	}
	// It has perfect locality but is disqualified anyway — locality alone is not enough.
	approx(t, "constant EdgeLocality", bad.EdgeLocality, 1.0, 0.001)
	if len(bad.Blocks) < 2 {
		t.Errorf("expected both cardinality and top-share blockers, got %v", bad.Blocks)
	}
	if good.Score <= bad.Score {
		t.Errorf("scores did not separate: tenantId %v vs constant %v", good.Score, bad.Score)
	}
}

func TestScoreCandidateRejectsSparseProperty(t *testing.T) {
	props := map[string]map[string]string{}
	for i := 0; i < 1000; i++ {
		id := itoa(i)
		vals := map[string]string{}
		if i < 300 { // present on only 30% of vertices
			vals["sparse"] = "v" + itoa(i)
		}
		props[id] = vals
	}
	c := scoreCandidate("sparse", props, nil, nil, len(props), DefaultCandidateOptions(), 1)
	if c.Viable() {
		t.Error("a property present on 30% of vertices was accepted as a partition key")
	}
	approx(t, "Coverage", c.Coverage, 0.3, 0.01)
}

func TestEstimatePhysicalPartitions(t *testing.T) {
	auto := int32(40000)
	manual := int32(400)
	cases := []struct {
		name  string
		facts cosmosql.ContainerFacts
		want  int
	}{
		{"autoscale 40k", cosmosql.ContainerFacts{AutoscaleMaxRU: &auto}, 4},
		{"manual 400", cosmosql.ContainerFacts{ManualThroughputRU: &manual}, 1},
		{"unknown", cosmosql.ContainerFacts{}, 1},
	}
	for _, tc := range cases {
		if got := estimatePhysicalPartitions(&tc.facts); got != tc.want {
			t.Errorf("%s: estimatePhysicalPartitions = %d, want %d", tc.name, got, tc.want)
		}
	}
}

func TestPricing(t *testing.T) {
	p := DefaultPricing()
	// 10,000 RU/s at $0.008 per 100 RU/s per hour over 730 hours.
	approx(t, "MonthlyUSD", p.MonthlyUSD(10000), 584, 0.5)
}

// Findings must fire on the conditions they claim to detect, and rank by severity.
func TestAnalyzeProducesRankedFindings(t *testing.T) {
	b := &Bundle{
		Facts:   &cosmosql.ContainerFacts{PartitionKeyPaths: []string{"/tenantId"}, PartitionKeyProperty: "tenantId"},
		Pricing: DefaultPricing(),
		Topology: &TopologyReport{
			TotalEdges: 1000, CrossEdges: 700, LocalEdges: 300,
			EdgeLabels: []EdgeStat{{Label: "member_of", Count: 800, Cross: 700, CrossRatio: 0.875}},
		},
		Skew: &SkewReport{
			Docs:          Distribution{Keys: 50, Mean: 100, Max: 4000, TopShare: 0.4, SkewFactor: 40},
			HotPartitions: []PartitionStat{{Key: "acme", Docs: 4000}},
		},
		Workload: &WorkloadReport{
			Queries: []QueryReport{{
				Name: "groups-for-user", Runs: 5, RUMean: 120, MaxFanout: 8,
				DocsScanned: 5000, ResultsReturned: 12, Selectivity: 0.0024,
				Throttled: 2, CallsPerDay: 500000, RUPerDay: 60000000,
			}},
		},
	}
	b.Analyze()

	ids := map[string]Severity{}
	for _, f := range b.Findings {
		ids[f.ID] = f.Severity
	}
	for _, want := range []string{"edge-locality", "partition-skew", "throttling", "query-fanout:groups-for-user", "selectivity:groups-for-user"} {
		if _, ok := ids[want]; !ok {
			t.Errorf("missing expected finding %q; got %v", want, keysOf(ids))
		}
	}
	if ids["edge-locality"] != Critical {
		t.Errorf("70%% cross-partition edges graded %v, want CRITICAL", ids["edge-locality"])
	}
	for i := 1; i < len(b.Findings); i++ {
		if b.Findings[i-1].Severity < b.Findings[i].Severity {
			t.Fatalf("findings are not sorted by descending severity: %v then %v",
				b.Findings[i-1].Severity, b.Findings[i].Severity)
		}
	}
}

// The projection is the number a migration decision hangs on, so pin its arithmetic.
func TestProjection(t *testing.T) {
	b := &Bundle{
		Facts:   &cosmosql.ContainerFacts{PartitionKeyPaths: []string{"/id"}, PartitionKeyProperty: "id"},
		Pricing: DefaultPricing(),
		Candidates: &CandidateReport{
			Current:    &Candidate{Property: "id", EdgeLocality: 0.20, Score: 0.4},
			Candidates: []Candidate{{Property: "tenantId", EdgeLocality: 0.90, Score: 0.9, Cardinality: 5000, Coverage: 1}},
		},
		Workload: &WorkloadReport{
			Queries: []QueryReport{
				{Name: "fanout", Runs: 1, RUMean: 100, MaxFanout: 4, CallsPerDay: 86400},
				{Name: "point", Runs: 1, RUMean: 100, MaxFanout: 1, CallsPerDay: 86400},
			},
			MeasuredRU: 200,
		},
	}
	b.Workload.Queries[0].RUPerDay = 100 * 86400
	b.Workload.Queries[1].RUPerDay = 100 * 86400
	b.Analyze()

	p := b.Projection
	if p == nil {
		t.Fatal("no projection produced for a clearly better candidate")
	}
	if p.CandidateKey != "tenantId" {
		t.Errorf("CandidateKey = %q, want tenantId", p.CandidateKey)
	}
	// 70 points of locality recovered out of the 80 that were cross-partition.
	approx(t, "LocalityGain", p.LocalityGain, 0.875, 0.001)
	// Fan-out query: 100 RU, of which (4-1)/4 = 75% is fan-out attributable;
	// 87.5% of that is removed -> 100 * (1 - 0.75*0.875) = 34.375.
	// Point query is untouched at 100. Total 134.375 of 200.
	approx(t, "ProjectedRU", p.ProjectedRU, 134.375, 0.01)
	approx(t, "RUReduction", p.RUReduction, 0.328, 0.001)
	if p.MonthlySavingsUSD <= 0 {
		t.Errorf("MonthlySavingsUSD = %v, want a positive saving", p.MonthlySavingsUSD)
	}
	if len(p.Caveats) == 0 {
		t.Error("projection shipped without caveats")
	}
}

func TestNoProjectionWhenCandidateIsNotBetter(t *testing.T) {
	b := &Bundle{
		Facts:   &cosmosql.ContainerFacts{PartitionKeyProperty: "tenantId"},
		Pricing: DefaultPricing(),
		Candidates: &CandidateReport{
			Current:    &Candidate{Property: "tenantId", EdgeLocality: 0.95},
			Candidates: []Candidate{{Property: "region", EdgeLocality: 0.30}},
		},
		Workload: &WorkloadReport{
			Queries:    []QueryReport{{Name: "q", Runs: 1, RUMean: 10, MaxFanout: 1}},
			MeasuredRU: 10,
		},
	}
	b.Analyze()
	if b.Projection != nil {
		t.Errorf("projected a migration that makes locality worse: %+v", b.Projection)
	}
}

// The index-everything rule is what points a reader at an oversized write bill, so it
// has to fire on the Cosmos default policy and grade up when documents are large.
func TestRuleIndexEverything(t *testing.T) {
	b := &Bundle{
		Pricing: DefaultPricing(),
		Facts:   &cosmosql.ContainerFacts{IndexedPaths: []string{"/*"}},
	}
	b.Analyze()
	f := findingByID(b.Findings, "index-everything")
	if f == nil {
		t.Fatal("index-everything finding did not fire for a /* policy")
	}
	if f.Severity != Medium {
		t.Errorf("severity = %v, want MEDIUM without an oversized average document", f.Severity)
	}

	b2 := &Bundle{
		Pricing: DefaultPricing(),
		Facts:   &cosmosql.ContainerFacts{IndexedPaths: []string{"/*"}},
		Skew:    &SkewReport{EstAvgDocBytes: 3000},
	}
	b2.Analyze()
	f2 := findingByID(b2.Findings, "index-everything")
	if f2 == nil {
		t.Fatal("index-everything finding did not fire with skew data present")
	}
	if f2.Severity != High {
		t.Errorf("severity = %v, want HIGH when avg doc size (3000) > 2048 bytes", f2.Severity)
	}

	b3 := &Bundle{
		Pricing: DefaultPricing(),
		Facts:   &cosmosql.ContainerFacts{IndexedPaths: []string{"/tenantId/?"}},
	}
	b3.Analyze()
	if findingByID(b3.Findings, "index-everything") != nil {
		t.Error("index-everything fired for an already-pruned indexing policy")
	}

	b4 := &Bundle{Pricing: DefaultPricing()}
	b4.Analyze()
	if findingByID(b4.Findings, "index-everything") != nil {
		t.Error("index-everything fired with no container facts at all")
	}
}

// Shadow properties are pure write-cost waste, so the rule must fire whenever
// candidate sampling found any and stay silent otherwise.
func TestRuleShadowProps(t *testing.T) {
	b := &Bundle{
		Pricing: DefaultPricing(),
		Candidates: &CandidateReport{
			Current:     &Candidate{Property: "id"},
			ShadowProps: []ShadowProp{{Base: "email", Shadow: "email_lc", Count: 500}},
		},
	}
	b.Analyze()
	f := findingByID(b.Findings, "shadow-props")
	if f == nil {
		t.Fatal("shadow-props finding did not fire with shadow properties present")
	}
	if f.Severity != Medium {
		t.Errorf("severity = %v, want MEDIUM", f.Severity)
	}
	if f.Evidence["pairCount"] != 1 {
		t.Errorf("evidence pairCount = %v, want 1", f.Evidence["pairCount"])
	}
	if f.Evidence["totalOccurrences"] != 500 {
		t.Errorf("evidence totalOccurrences = %v, want 500", f.Evidence["totalOccurrences"])
	}

	b2 := &Bundle{
		Pricing:    DefaultPricing(),
		Candidates: &CandidateReport{Current: &Candidate{Property: "id"}},
	}
	b2.Analyze()
	if findingByID(b2.Findings, "shadow-props") != nil {
		t.Error("shadow-props fired with no shadow properties detected")
	}

	b3 := &Bundle{Pricing: DefaultPricing()}
	b3.Analyze()
	if findingByID(b3.Findings, "shadow-props") != nil {
		t.Error("shadow-props fired with no candidate report at all")
	}
}

func findingByID(fs []Finding, id string) *Finding {
	for i := range fs {
		if fs[i].ID == id {
			return &fs[i]
		}
	}
	return nil
}

func TestQuantileOf(t *testing.T) {
	v := []float64{5, 1, 4, 2, 3}
	approx(t, "p50", quantileOf(v, 0.5), 3, 0.001)
	approx(t, "p95", quantileOf(v, 0.95), 5, 0.001)
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b []byte
	for i > 0 {
		b = append([]byte{byte('0' + i%10)}, b...)
		i /= 10
	}
	return string(b)
}

func keysOf(m map[string]Severity) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
