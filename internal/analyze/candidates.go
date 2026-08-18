package analyze

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
)

// CandidateReport ranks alternative partition keys against the current one.
//
// The ranking is driven by a sample, not the whole graph, so the numbers are estimates
// with a stated sample size. What they are good for is ordering: telling you which
// property is worth the cost of a migration, and roughly how much fan-out it removes.
type CandidateReport struct {
	VertexSample int `json:"vertexSample"`
	EdgeSample   int `json:"edgeSample"`
	// ResolvedEdges is how many sampled edges had both endpoints inside the vertex
	// sample. Locality is measured over these only.
	ResolvedEdges int `json:"resolvedEdges"`

	Current    *Candidate  `json:"current"`
	Candidates []Candidate `json:"candidates"`

	// ShadowProps are base/lowercase property pairs (e.g. "email" / "email_lc") found
	// together on sampled vertices — the signature of an application writing a
	// case-folded duplicate instead of relying on a query-time transform.
	ShadowProps []ShadowProp `json:"shadowProps,omitempty"`

	ScanChargeRU float64 `json:"scanChargeRu"`
}

// Candidate is one possible partition key with its measured properties.
type Candidate struct {
	Property string `json:"property"`
	// Derived marks a key that does not exist on the documents today and would have to
	// be written during migration (a concatenation of two existing properties).
	Derived bool `json:"derived"`

	Coverage    float64      `json:"coverage"`
	Cardinality int          `json:"cardinality"`
	Values      Distribution `json:"valueDistribution"`

	// EdgeLocality is the fraction of resolvable edges whose two endpoints would land
	// in the same partition under this key. This is the number that predicts how much
	// traversal fan-out disappears after a migration.
	EdgeLocality float64 `json:"edgeLocality"`

	Score  float64  `json:"score"`
	Blocks []string `json:"blockers,omitempty"`
	Notes  []string `json:"notes,omitempty"`
}

// Viable reports whether a candidate cleared every hard disqualifier.
func (c Candidate) Viable() bool { return len(c.Blocks) == 0 }

// CandidateOptions tunes the sampling and the disqualifier thresholds.
type CandidateOptions struct {
	VertexSample int
	EdgeSample   int
	// MinCoverage is the fraction of vertices that must carry a property before it can
	// be a partition key. A key that is missing on some documents cannot be one.
	MinCoverage float64
	// MinCardinality guards against keys too coarse to spread over physical partitions.
	MinCardinality int
	// MaxTopShare is the largest fraction of the graph any single key value may hold.
	MaxTopShare float64
	// Pairs enables derived two-property composite candidates.
	Pairs bool
}

func DefaultCandidateOptions() CandidateOptions {
	return CandidateOptions{
		VertexSample:   20000,
		EdgeSample:     20000,
		MinCoverage:    0.95,
		MinCardinality: 100,
		MaxTopShare:    0.10,
		Pairs:          true,
	}
}

type edgeRow struct {
	Src   string `json:"src"`
	Sink  string `json:"sink"`
	Label any    `json:"label"`
}

// Candidates samples the graph and scores every plausible partition key.
func Candidates(ctx context.Context, sq *cosmosql.Client, facts *cosmosql.ContainerFacts, opt CandidateOptions) (*CandidateReport, error) {
	rep := &CandidateReport{}

	// Vertices are read whole because candidate properties are not known in advance.
	vres, err := sq.Query(ctx,
		fmt.Sprintf("SELECT TOP %d * FROM c WHERE NOT IS_DEFINED(c._isEdge)", opt.VertexSample), opt.VertexSample)
	rep.ScanChargeRU += vres.ChargeRU
	if err != nil {
		return nil, fmt.Errorf("sample vertices: %w", err)
	}

	// props[id] holds every candidate value for one vertex, including its current key.
	props := make(map[string]map[string]string, len(vres.Rows))
	// present[name] counts how many sampled vertices carry the property.
	present := make(map[string]int)
	multiValued := make(map[string]bool)
	// shadowCounts[base] counts sampled vertices carrying both "base" and "base_lc" —
	// see ShadowProps on CandidateReport.
	shadowCounts := make(map[string]int)

	pkProp := facts.PartitionKeyProperty
	for _, row := range vres.Rows {
		var doc graphmodel.Doc
		if err := json.Unmarshal(row, &doc); err != nil {
			continue
		}
		vals := make(map[string]string)
		for _, name := range doc.PropNames() {
			v, multi, ok := doc.Prop(name)
			if !ok {
				continue
			}
			if multi {
				multiValued[name] = true
			}
			vals[name] = v
			present[name]++
		}
		// The partition key is stored flat rather than in a property envelope, and is
		// skipped by PropNames if its name looks like a system field, so add it here.
		if _, already := vals[pkProp]; pkProp != "" && !already {
			if pkv, _, ok := doc.Prop(pkProp); ok {
				vals[pkProp] = pkv
				present[pkProp]++
			}
		}
		// Shadow-property detection piggybacks on this same pass, at near-zero extra
		// cost, since vals is already built for every sampled vertex.
		for _, base := range shadowBasesIn(vals) {
			shadowCounts[base]++
		}
		props[doc.ID] = vals
	}
	rep.VertexSample = len(props)
	if rep.VertexSample == 0 {
		return nil, fmt.Errorf("vertex sample was empty; the container may hold no vertices")
	}
	if len(shadowCounts) > 0 {
		rep.ShadowProps = make([]ShadowProp, 0, len(shadowCounts))
		for base, n := range shadowCounts {
			rep.ShadowProps = append(rep.ShadowProps, ShadowProp{Base: base, Shadow: base + "_lc", Count: n})
		}
		sort.Slice(rep.ShadowProps, func(i, j int) bool {
			if rep.ShadowProps[i].Count != rep.ShadowProps[j].Count {
				return rep.ShadowProps[i].Count > rep.ShadowProps[j].Count
			}
			return rep.ShadowProps[i].Base < rep.ShadowProps[j].Base
		})
	}

	// Edges only need their endpoints, so project them and keep the scan cheap.
	edges, ru, err := cosmosql.QueryInto[edgeRow](ctx, sq, fmt.Sprintf(
		"SELECT TOP %d c._vertexId AS src, c._sink AS sink, c.label AS label FROM c WHERE IS_DEFINED(c._isEdge)",
		opt.EdgeSample), opt.EdgeSample)
	rep.ScanChargeRU += ru
	if err != nil {
		return nil, fmt.Errorf("sample edges: %w", err)
	}
	rep.EdgeSample = len(edges)

	// Only edges with both endpoints in the vertex sample can be judged for locality.
	resolved := edges[:0:0]
	for _, e := range edges {
		if _, ok := props[e.Src]; !ok {
			continue
		}
		if _, ok := props[e.Sink]; !ok {
			continue
		}
		resolved = append(resolved, e)
	}
	rep.ResolvedEdges = len(resolved)

	names := candidateNames(present, rep.VertexSample, opt.MinCoverage, pkProp)
	if opt.Pairs {
		names = append(names, pairNames(names, props, resolved, pkProp)...)
	}

	estPhysical := estimatePhysicalPartitions(facts)
	for _, name := range names {
		c := scoreCandidate(name, props, resolved, present, rep.VertexSample, opt, estPhysical)
		if multiValued[name] {
			c.Blocks = append(c.Blocks,
				"property is multi-valued on some vertices; a partition key must be a single scalar")
		}
		if name == pkProp {
			c.Notes = append(c.Notes, "this is the container's current partition key")
			cc := c
			rep.Current = &cc
			continue
		}
		rep.Candidates = append(rep.Candidates, c)
	}

	sort.Slice(rep.Candidates, func(i, j int) bool {
		if rep.Candidates[i].Viable() != rep.Candidates[j].Viable() {
			return rep.Candidates[i].Viable()
		}
		return rep.Candidates[i].Score > rep.Candidates[j].Score
	})
	return rep, nil
}

// scoreCandidate measures one property and reduces it to a single comparable score.
//
// The weights encode the priority order for a Gremlin workload: keeping traversals
// inside one partition matters most, because that is what removes fan-out from every
// query at once; an even spread matters next, because that is what stops one physical
// partition from throttling; coverage and cardinality are mostly hygiene, but a key
// that fails either is unusable regardless of the rest.
func scoreCandidate(
	name string,
	props map[string]map[string]string,
	edges []edgeRow,
	present map[string]int,
	vertexSample int,
	opt CandidateOptions,
	estPhysical int,
) Candidate {
	c := Candidate{Property: name, Derived: strings.Contains(name, "+")}

	counts := make(map[string]float64)
	have := 0
	for _, vals := range props {
		v, ok := compositeValue(name, vals)
		if !ok {
			continue
		}
		have++
		counts[v]++
	}
	c.Coverage = float64(have) / float64(vertexSample)
	c.Cardinality = len(counts)

	series := make([]float64, 0, len(counts))
	for _, n := range counts {
		series = append(series, n)
	}
	c.Values = Summarize(series)

	if len(edges) > 0 {
		var local int
		for _, e := range edges {
			sv, sok := compositeValue(name, props[e.Src])
			tv, tok := compositeValue(name, props[e.Sink])
			if sok && tok && sv == tv {
				local++
			}
		}
		c.EdgeLocality = float64(local) / float64(len(edges))
	}

	// Cardinality only needs to comfortably exceed the physical partition count; past
	// that, more distinct values buy nothing, so the score saturates.
	target := float64(estPhysical) * 100
	if target < float64(opt.MinCardinality) {
		target = float64(opt.MinCardinality)
	}
	cardScore := 1.0
	if c.Cardinality > 0 && float64(c.Cardinality) < target {
		cardScore = math.Log1p(float64(c.Cardinality)) / math.Log1p(target)
	}

	c.Score = 0.45*c.EdgeLocality +
		0.25*c.Values.Evenness() +
		0.15*c.Coverage +
		0.15*cardScore

	if c.Coverage < opt.MinCoverage {
		c.Blocks = append(c.Blocks, fmt.Sprintf(
			"present on only %.1f%% of sampled vertices (need %.0f%%)", c.Coverage*100, opt.MinCoverage*100))
	}
	if c.Cardinality < opt.MinCardinality {
		c.Blocks = append(c.Blocks, fmt.Sprintf(
			"only %d distinct values; too coarse to spread across ~%d physical partitions",
			c.Cardinality, estPhysical))
	}
	if c.Values.TopShare > opt.MaxTopShare {
		c.Blocks = append(c.Blocks, fmt.Sprintf(
			"largest value holds %.1f%% of sampled vertices (max %.0f%%); it would become a hot partition",
			c.Values.TopShare*100, opt.MaxTopShare*100))
	}
	if c.Derived {
		c.Notes = append(c.Notes,
			"derived key: migration must write this concatenated property onto every document")
	}
	return c
}

// shadowBasesIn returns every property name in vals that also has a "*_lc" counterpart
// present on the same vertex — e.g. "email" is returned if both "email" and "email_lc"
// are set. Presence, not value equality, is the signal: the whole point of a shadow
// property is that its value is a case-folded copy of the base's, so comparing values
// would just be re-deriving what the naming convention already tells us.
func shadowBasesIn(vals map[string]string) []string {
	var bases []string
	for name := range vals {
		base, ok := strings.CutSuffix(name, "_lc")
		if !ok || base == "" {
			continue
		}
		if _, ok := vals[base]; ok {
			bases = append(bases, base)
		}
	}
	return bases
}

// compositeValue resolves a candidate name, which is either a property name or several
// names joined by '+' describing a derived concatenation, by delegating to
// graphmodel.CompositeKeyValue — the single shared implementation of the derived-key
// contract (see that function's doc comment).
func compositeValue(name string, vals map[string]string) (string, bool) {
	return graphmodel.CompositeKeyValue(strings.Split(name, "+"), vals)
}

// candidateNames selects properties carried by enough of the sample to be worth scoring.
func candidateNames(present map[string]int, sample int, minCoverage float64, pkProp string) []string {
	var names []string
	for name, n := range present {
		// Score anything at half the coverage bar so the report can explain why a
		// near-miss was rejected instead of silently dropping it.
		if float64(n)/float64(sample) < minCoverage/2 {
			continue
		}
		names = append(names, name)
	}
	if _, ok := present[pkProp]; !ok && pkProp != "" {
		names = append(names, pkProp)
	}
	sort.Strings(names)
	return names
}

// pairNames proposes derived two-property keys from the properties with the best
// standalone edge locality, since those are the pairs most likely to improve on it.
func pairNames(names []string, props map[string]map[string]string, edges []edgeRow, pkProp string) []string {
	if len(edges) == 0 || len(names) < 2 {
		return nil
	}
	type ranked struct {
		name  string
		local float64
	}
	var rs []ranked
	for _, n := range names {
		if n == pkProp {
			continue
		}
		var local int
		for _, e := range edges {
			sv, sok := compositeValue(n, props[e.Src])
			tv, tok := compositeValue(n, props[e.Sink])
			if sok && tok && sv == tv {
				local++
			}
		}
		rs = append(rs, ranked{n, float64(local) / float64(len(edges))})
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i].local > rs[j].local })
	if len(rs) > 4 {
		rs = rs[:4]
	}
	var pairs []string
	for i := 0; i < len(rs); i++ {
		for j := i + 1; j < len(rs); j++ {
			pairs = append(pairs, rs[i].name+"+"+rs[j].name)
		}
	}
	return pairs
}

// estimatePhysicalPartitions approximates the physical partition count from the
// provisioned throughput, since Cosmos splits at roughly 10K RU/s per partition.
// It is only used to set a cardinality target, so a rough figure is enough.
func estimatePhysicalPartitions(facts *cosmosql.ContainerFacts) int {
	ru := facts.MaxRU()
	if ru <= 0 {
		return 1
	}
	n := int(math.Ceil(float64(ru) / 10000))
	if n < 1 {
		return 1
	}
	return n
}
