package analyze

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
)

// Severity ranks a finding by how much it is costing today.
type Severity int

const (
	Info Severity = iota
	Low
	Medium
	High
	Critical
)

func (s Severity) String() string {
	switch s {
	case Critical:
		return "CRITICAL"
	case High:
		return "HIGH"
	case Medium:
		return "MEDIUM"
	case Low:
		return "LOW"
	default:
		return "INFO"
	}
}

func (s Severity) MarshalJSON() ([]byte, error) { return []byte(`"` + s.String() + `"`), nil }

// UnmarshalJSON accepts the label strings MarshalJSON emits, case-insensitively, and
// also bare integers (forward compat with any encoder that skips the custom marshaler).
// This is what lets a bundle written by report.JSON be read back by the offline verify
// command; without it, Findings could be produced but never re-decoded.
func (s *Severity) UnmarshalJSON(b []byte) error {
	var n int
	if err := json.Unmarshal(b, &n); err == nil {
		*s = Severity(n)
		return nil
	}
	var str string
	if err := json.Unmarshal(b, &str); err != nil {
		return fmt.Errorf("severity: %w", err)
	}
	switch strings.ToUpper(str) {
	case "CRITICAL":
		*s = Critical
	case "HIGH":
		*s = High
	case "MEDIUM":
		*s = Medium
	case "LOW":
		*s = Low
	case "INFO":
		*s = Info
	default:
		return fmt.Errorf("severity: unknown value %q", str)
	}
	return nil
}

// Finding is one diagnosed problem with the evidence behind it.
type Finding struct {
	ID       string         `json:"id"`
	Severity Severity       `json:"severity"`
	Title    string         `json:"title"`
	Detail   string         `json:"detail"`
	Action   string         `json:"action"`
	Evidence map[string]any `json:"evidence,omitempty"`
}

// Bundle is everything cosmoscope collected in one run.
type Bundle struct {
	Facts      *cosmosql.ContainerFacts `json:"container"`
	Skew       *SkewReport              `json:"skew,omitempty"`
	Topology   *TopologyReport          `json:"topology,omitempty"`
	Candidates *CandidateReport         `json:"candidates,omitempty"`
	Workload   *WorkloadReport          `json:"workload,omitempty"`

	// IndexAdvice is the indexing-policy read of the container: whether it indexes
	// everything, what the workload actually queries, and a ready-to-apply policy.
	IndexAdvice *IndexAdvice `json:"indexAdvice,omitempty"`

	Findings   []Finding    `json:"findings"`
	Projection *Projection  `json:"projection,omitempty"`
	Pricing    PricingModel `json:"pricing"`
}

// PricingModel converts RU/s into money. The default is Azure list price for
// provisioned throughput in a single-region account; adjust for your region and any
// reserved-capacity discount before quoting the number to anyone.
type PricingModel struct {
	USDPer100RUPerHour float64 `json:"usdPer100RuPerHour"`
	HoursPerMonth      float64 `json:"hoursPerMonth"`
}

func DefaultPricing() PricingModel {
	return PricingModel{USDPer100RUPerHour: 0.008, HoursPerMonth: 730}
}

// MonthlyUSD converts a provisioned RU/s figure into a monthly cost.
func (p PricingModel) MonthlyUSD(ruPerSecond float64) float64 {
	return ruPerSecond / 100 * p.USDPer100RUPerHour * p.HoursPerMonth
}

// Projection estimates what re-partitioning onto a candidate key would buy.
//
// The model is deliberately simple and stated in full so the number can be argued
// with: a traversal step that fans out to F partitions is assumed to cost F times what
// the same step costs against one partition, so the fan-out-attributable share of a
// query's charge is (F-1)/F. Migrating to a key with better edge locality is assumed to
// remove that share in proportion to how much of the remaining cross-partition
// connectivity the new key eliminates. Real savings depend on index policy and result
// size too, so treat this as an order-of-magnitude estimate that justifies a
// measurement, not a guarantee.
type Projection struct {
	CandidateKey string `json:"candidateKey"`

	CurrentEdgeLocality   float64 `json:"currentEdgeLocality"`
	CandidateEdgeLocality float64 `json:"candidateEdgeLocality"`
	// LocalityGain is the share of today's cross-partition edges the new key removes.
	LocalityGain float64 `json:"localityGain"`

	MeasuredRU  float64 `json:"measuredRu"`
	ProjectedRU float64 `json:"projectedRu"`
	RUReduction float64 `json:"ruReduction"`

	CurrentRUPerSecond   float64 `json:"currentRuPerSecond,omitempty"`
	ProjectedRUPerSecond float64 `json:"projectedRuPerSecond,omitempty"`
	CurrentMonthlyUSD    float64 `json:"currentMonthlyUsd,omitempty"`
	ProjectedMonthlyUSD  float64 `json:"projectedMonthlyUsd,omitempty"`
	MonthlySavingsUSD    float64 `json:"monthlySavingsUsd,omitempty"`

	Caveats []string `json:"caveats"`
}

// Analyze runs every rule over the collected reports and returns the bundle with
// findings and, where possible, a migration projection attached.
func (b *Bundle) Analyze() {
	b.Findings = nil
	if b.Pricing.HoursPerMonth == 0 {
		b.Pricing = DefaultPricing()
	}
	if b.Facts != nil {
		b.IndexAdvice = BuildIndexAdvice(b.Facts, b.Candidates, b.Workload)
	}

	b.ruleEdgeLocality()
	b.rulePartitionSkew()
	b.ruleLogicalPartitionSize()
	b.ruleQueryFanout()
	b.ruleSelectivity()
	b.ruleThrottling()
	b.ruleCapacity()
	b.ruleBetterKey()
	b.ruleIndexEverything()
	b.ruleShadowProps()

	sort.SliceStable(b.Findings, func(i, j int) bool {
		return b.Findings[i].Severity > b.Findings[j].Severity
	})
	b.Projection = b.project()
}

func (b *Bundle) add(f Finding) { b.Findings = append(b.Findings, f) }

func (b *Bundle) ruleEdgeLocality() {
	t := b.Topology
	if t == nil || t.TotalEdges == 0 {
		return
	}
	ratio := t.CrossPartitionRatio()
	sev := Info
	switch {
	case ratio >= 0.6:
		sev = Critical
	case ratio >= 0.35:
		sev = High
	case ratio >= 0.15:
		sev = Medium
	case ratio > 0.05:
		sev = Low
	default:
		return
	}
	worst := ""
	if len(t.EdgeLabels) > 0 {
		worst = fmt.Sprintf("%s (%.0f%% of its %.0f edges cross)",
			t.EdgeLabels[0].Label, t.EdgeLabels[0].CrossRatio*100, t.EdgeLabels[0].Count)
	}
	b.add(Finding{
		ID:       "edge-locality",
		Severity: sev,
		Title:    fmt.Sprintf("%.1f%% of edges cross a partition boundary", ratio*100),
		Detail: "An edge document lives in its source vertex's partition. When its target " +
			"is in another partition, every traversal that follows it forces the backend " +
			"into a cross-partition read. This is the root cause behind fan-out in the " +
			"query profiles and the largest single lever on the RU bill.",
		Action: "Re-partition so that the vertices a traversal walks between share a key. " +
			"See the ranked candidates for which property does that best.",
		Evidence: map[string]any{
			"crossEdges":  t.CrossEdges,
			"localEdges":  t.LocalEdges,
			"totalEdges":  t.TotalEdges,
			"worstLabel":  worst,
			"partitionBy": b.Facts.PartitionKeyPaths,
		},
	})
}

func (b *Bundle) rulePartitionSkew() {
	s := b.Skew
	if s == nil || s.Docs.Keys == 0 {
		return
	}
	sev := Info
	switch {
	case s.Docs.TopShare >= 0.25 || s.Docs.SkewFactor >= 50:
		sev = Critical
	case s.Docs.TopShare >= 0.10 || s.Docs.SkewFactor >= 20:
		sev = High
	case s.Docs.TopShare >= 0.05 || s.Docs.SkewFactor >= 10:
		sev = Medium
	default:
		return
	}
	hottest := ""
	if len(s.HotPartitions) > 0 {
		hottest = s.HotPartitions[0].Key
	}
	b.add(Finding{
		ID:       "partition-skew",
		Severity: sev,
		Title: fmt.Sprintf("Logical partitions are uneven: largest holds %.1f%% of documents (skew factor %.1fx)",
			s.Docs.TopShare*100, s.Docs.SkewFactor),
		Detail: "Cosmos distributes RU/s evenly across physical partitions, not across your " +
			"data. A logical partition far larger than the mean concentrates traffic onto " +
			"one physical partition, which then throttles while the container as a whole " +
			"looks under-utilised — the usual reason provisioned throughput gets raised " +
			"without fixing the latency.",
		Action: "Choose a key with a flatter value distribution, or add a synthetic suffix " +
			"to spread the hottest values.",
		Evidence: map[string]any{
			"logicalPartitions": s.Docs.Keys,
			"meanDocs":          s.Docs.Mean,
			"maxDocs":           s.Docs.Max,
			"gini":              s.Docs.Gini,
			"top10Share":        s.Docs.Top10Share,
			"hottestKey":        hottest,
		},
	})
}

func (b *Bundle) ruleLogicalPartitionSize() {
	s := b.Skew
	if s == nil || s.EstAvgDocBytes == 0 || len(s.HotPartitions) == 0 {
		return
	}
	top := s.HotPartitions[0]
	used := top.EstBytes / LogicalPartitionLimitBytes
	sev := Info
	switch {
	case used >= 0.8:
		sev = Critical
	case used >= 0.5:
		sev = High
	case used >= 0.25:
		sev = Medium
	default:
		return
	}
	b.add(Finding{
		ID:       "logical-partition-size",
		Severity: sev,
		Title: fmt.Sprintf("Largest logical partition is at an estimated %.0f%% of the 20 GB limit",
			used*100),
		Detail: "A single logical partition key cannot exceed 20 GB. This is a hard limit: " +
			"writes to that key start failing outright once it is reached, and no amount " +
			"of provisioned throughput changes that.",
		Action: "Re-partition on a finer key before this partition fills. This one is a " +
			"deadline, not an optimisation.",
		Evidence: map[string]any{
			"key":            top.Key,
			"documents":      top.Docs,
			"estBytes":       top.EstBytes,
			"estAvgDocBytes": s.EstAvgDocBytes,
			"note":           "size is estimated from a sampled mean document size, not measured",
		},
	})
}

func (b *Bundle) ruleQueryFanout() {
	w := b.Workload
	if w == nil {
		return
	}
	type hit struct {
		q      QueryReport
		weight float64
	}
	var hits []hit
	for _, q := range w.Queries {
		if q.MaxFanout <= 1 {
			continue
		}
		weight := q.RUMean
		if q.CallsPerDay > 0 {
			weight = q.RUPerDay
		}
		hits = append(hits, hit{q, weight})
	}
	if len(hits) == 0 {
		return
	}
	sort.Slice(hits, func(i, j int) bool { return hits[i].weight > hits[j].weight })

	for _, h := range hits {
		q := h.q
		sev := Medium
		switch {
		case q.MaxFanout >= 10:
			sev = High
		case q.MaxFanout >= 4:
			sev = Medium
		default:
			sev = Low
		}
		if q.RUPerDay > 0 && b.Pricing.MonthlyUSD(q.RUPerDay/86400) > 100 {
			sev = High
		}
		steps := ""
		if q.Plan != nil {
			for _, s := range q.Plan.FanoutSteps() {
				if steps != "" {
					steps += ", "
				}
				steps += fmt.Sprintf("%s(fanout=%.0f)", s.Name, s.Fanout())
			}
		}
		b.add(Finding{
			ID:       "query-fanout:" + q.Name,
			Severity: sev,
			Title: fmt.Sprintf("Query %q fans out to %.0f partitions (%.1f RU mean)",
				q.Name, q.MaxFanout, q.RUMean),
			Detail: "executionProfile reports this traversal touching more than one " +
				"partition. Cost and tail latency scale with that fan-out, and it grows " +
				"as the container splits into more physical partitions — so this query " +
				"gets more expensive over time even if the data does not change shape.",
			Action: "Give the traversal a partition key predicate, or re-partition so its " +
				"start and end vertices co-locate.",
			Evidence: map[string]any{
				"gremlin":     q.Gremlin,
				"fanoutSteps": steps,
				"ruMean":      q.RUMean,
				"ruP95":       q.RUP95,
				"ruPerDay":    q.RUPerDay,
				"docsScanned": q.DocsScanned,
			},
		})
	}
}

func (b *Bundle) ruleSelectivity() {
	w := b.Workload
	if w == nil {
		return
	}
	for _, q := range w.Queries {
		if q.DocsScanned < 100 || q.Selectivity == 0 || q.Selectivity > 0.05 {
			continue
		}
		b.add(Finding{
			ID:       "selectivity:" + q.Name,
			Severity: Medium,
			Title: fmt.Sprintf("Query %q reads %.0f documents to return %.0f",
				q.Name, q.DocsScanned, q.ResultsReturned),
			Detail: "The traversal is discarding almost everything it reads. Whatever filter " +
				"is doing that work is being applied after the read rather than as part of " +
				"it, so you are paying RU for documents that never reach the caller.",
			Action: "Move the filter into the lookup — a has() on an indexed property, or a " +
				"partition key predicate — rather than filtering after the fact.",
			Evidence: map[string]any{
				"gremlin":     q.Gremlin,
				"selectivity": q.Selectivity,
				"ruMean":      q.RUMean,
			},
		})
	}
}

func (b *Bundle) ruleThrottling() {
	w := b.Workload
	if w == nil {
		return
	}
	var total int
	var names []string
	for _, q := range w.Queries {
		if q.Throttled > 0 {
			total += q.Throttled
			names = append(names, q.Name)
		}
	}
	if total == 0 {
		return
	}
	b.add(Finding{
		ID:       "throttling",
		Severity: High,
		Title:    fmt.Sprintf("Cosmos returned 429 on %d request(s) during profiling", total),
		Detail: "The container hit its provisioned RU/s ceiling while running a handful of " +
			"queries. If a profiling run alone is enough to throttle, production traffic " +
			"is being retried and the latency your users see includes that backoff.",
		Action: "Treat this as a symptom: reducing fan-out lowers RU per query, which is " +
			"cheaper than raising provisioned throughput.",
		Evidence: map[string]any{"queries": names},
	})
}

func (b *Bundle) ruleCapacity() {
	w := b.Workload
	if w == nil || b.Facts == nil {
		return
	}
	projected := w.ProjectedRUPerSecond()
	if projected == 0 {
		return
	}
	max := float64(b.Facts.MaxRU())
	f := Finding{
		ID:       "capacity",
		Severity: Info,
		Title: fmt.Sprintf("Workload implies %.0f RU/s sustained (~$%.0f/month at list price)",
			projected, b.Pricing.MonthlyUSD(projected)),
		Detail: "Projected from the measured mean charge per query and the callsPerDay " +
			"declared in the workload file. Accuracy depends entirely on those volumes " +
			"being right.",
		Action:   "Compare against the container's provisioned throughput before sizing.",
		Evidence: map[string]any{"provisionedRu": max, "projectedRuPerSecond": projected},
	}
	if max > 0 && projected > max*0.7 {
		f.Severity = High
		f.Title = fmt.Sprintf("Workload implies %.0f RU/s against %.0f provisioned (%.0f%% of ceiling)",
			projected, max, projected/max*100)
	}
	b.add(f)
}

func (b *Bundle) ruleBetterKey() {
	c := b.Candidates
	if c == nil || c.Current == nil || len(c.Candidates) == 0 {
		return
	}
	var best *Candidate
	for i := range c.Candidates {
		if c.Candidates[i].Viable() {
			best = &c.Candidates[i]
			break
		}
	}
	if best == nil {
		b.add(Finding{
			ID:       "no-viable-key",
			Severity: Medium,
			Title:    "No existing property is a viable replacement partition key",
			Detail: "Every candidate failed at least one hard requirement — coverage, " +
				"cardinality, or an unacceptably large single value. That does not mean " +
				"the current key is fine; it means the fix needs a property that does not " +
				"exist yet.",
			Action: "Design a synthetic key (for example tenant plus a bucketed hash of the " +
				"vertex id) and write it during migration.",
		})
		return
	}
	gain := best.EdgeLocality - c.Current.EdgeLocality
	if gain < 0.10 && best.Score-c.Current.Score < 0.10 {
		return
	}
	sev := Medium
	if gain >= 0.4 {
		sev = High
	}
	b.add(Finding{
		ID:       "better-key",
		Severity: sev,
		Title: fmt.Sprintf("Partitioning on %q would keep %.0f%% of edges local, up from %.0f%%",
			best.Property, best.EdgeLocality*100, c.Current.EdgeLocality*100),
		Detail: "Measured over a sample of edges whose endpoints were both present in the " +
			"vertex sample. Edges that become local stop forcing cross-partition reads " +
			"during traversal.",
		Action: "Validate on a copy before committing: the partition key of a Cosmos " +
			"container cannot be changed in place, so this means a new container and a " +
			"backfill.",
		Evidence: map[string]any{
			"candidate":            best.Property,
			"candidateScore":       best.Score,
			"currentScore":         c.Current.Score,
			"candidateCardinality": best.Cardinality,
			"candidateTopShare":    best.Values.TopShare,
			"derived":              best.Derived,
			"resolvedEdgeSample":   c.ResolvedEdges,
		},
	})
}

func (b *Bundle) ruleIndexEverything() {
	f := b.Facts
	if f == nil || !indexesEverything(f) {
		return
	}
	sev := Medium
	var avgBytes float64
	if b.Skew != nil {
		avgBytes = b.Skew.EstAvgDocBytes
		if avgBytes > 2048 {
			sev = High
		}
	}
	detail := "The indexing policy includes every path (\"/*\") and excludes essentially " +
		"nothing. Every write pays index-maintenance RU for every property on the " +
		"document, whether or not it is ever queried, and every property adds to the " +
		"index's own storage footprint."
	if b.Candidates != nil {
		distinct := len(b.Candidates.Candidates)
		if b.Candidates.Current != nil {
			distinct++
		}
		detail += fmt.Sprintf(" The vertex sample carried %d distinct properties across "+
			"%d vertices; all of them are being indexed today.", distinct, b.Candidates.VertexSample)
	}
	b.add(Finding{
		ID:       "index-everything",
		Severity: sev,
		Title:    "Indexing policy covers every path — write RU is paying for properties nobody queries",
		Detail:   detail,
		Action: "Replace the default with an include-list policy: the partition key, the " +
			"Gremlin system paths, and only the properties the workload actually " +
			"filters or projects on. docs/tuning/indexing-policy.recommended.json in " +
			"this repo is a template for that shape; -index-policy-out writes one " +
			"tailored to this run's measured workload straight to a file (the JSON " +
			"bundle's indexAdvice.recommendedPolicy field carries the same document).",
		Evidence: map[string]any{
			"includedPaths": len(f.IndexedPaths),
			"excludedPaths": len(f.ExcludedPaths),
			"avgDocBytes":   avgBytes,
		},
	})
}

func (b *Bundle) ruleShadowProps() {
	c := b.Candidates
	if c == nil || len(c.ShadowProps) == 0 {
		return
	}
	var totalOccurrences int
	var top []string
	for i, sp := range c.ShadowProps {
		totalOccurrences += sp.Count
		if i < 5 {
			top = append(top, fmt.Sprintf("%s/%s (%d)", sp.Base, sp.Shadow, sp.Count))
		}
	}
	b.add(Finding{
		ID:       "shadow-props",
		Severity: Medium,
		Title: fmt.Sprintf("%d shadow lowercase properties found in the vertex sample",
			len(c.ShadowProps)),
		Detail: fmt.Sprintf("%d distinct base/shadow property pairs (for example %q and "+
			"%q) were found together on sampled vertices — the signature of an "+
			"application writing a case-folded duplicate at write time instead of "+
			"folding case at query time. Top pairs by count: %s.",
			len(c.ShadowProps), c.ShadowProps[0].Base, c.ShadowProps[0].Shadow,
			strings.Join(top, ", ")),
		Action: "Stop writing the *_lc duplicate: store the canonical value once and keep " +
			"any display-cased form in a property excluded from the indexing policy. " +
			"For data already carrying the duplicate, `migrate copy -drop-props-suffix " +
			"_lc` removes it during the migration-time rewrite.",
		Evidence: map[string]any{
			"pairCount":        len(c.ShadowProps),
			"totalOccurrences": totalOccurrences,
		},
	})
}

// project estimates the RU and cost effect of moving to the best viable candidate.
func (b *Bundle) project() *Projection {
	c := b.Candidates
	w := b.Workload
	if c == nil || c.Current == nil || w == nil || w.MeasuredRU == 0 {
		return nil
	}
	var best *Candidate
	for i := range c.Candidates {
		if c.Candidates[i].Viable() {
			best = &c.Candidates[i]
			break
		}
	}
	if best == nil || best.EdgeLocality <= c.Current.EdgeLocality {
		return nil
	}

	// How much of today's remaining cross-partition connectivity the new key removes.
	remaining := 1 - c.Current.EdgeLocality
	gain := 0.0
	if remaining > 0 {
		gain = (best.EdgeLocality - c.Current.EdgeLocality) / remaining
	}

	p := &Projection{
		CandidateKey:          best.Property,
		CurrentEdgeLocality:   c.Current.EdgeLocality,
		CandidateEdgeLocality: best.EdgeLocality,
		LocalityGain:          gain,
		Caveats: []string{
			"Fan-out cost is modelled as linear in the number of partitions touched.",
			"Edge locality is measured on a sample, not the whole graph.",
			"Assumes the workload file reflects real query mix and volumes.",
			"Ignores index policy, which can dominate RU on write-heavy containers.",
			"Cost uses list price for provisioned throughput in one region.",
		},
	}

	for _, q := range w.Queries {
		if q.Runs == 0 {
			continue
		}
		total := q.RUMean * float64(q.Runs)
		p.MeasuredRU += total
		if q.MaxFanout <= 1 {
			p.ProjectedRU += total
			continue
		}
		// Share of the charge attributable to touching more than one partition.
		fanoutShare := (q.MaxFanout - 1) / q.MaxFanout
		p.ProjectedRU += total * (1 - fanoutShare*gain)
	}
	if p.MeasuredRU > 0 {
		p.RUReduction = 1 - p.ProjectedRU/p.MeasuredRU
	}

	if rps := w.ProjectedRUPerSecond(); rps > 0 {
		p.CurrentRUPerSecond = rps
		p.ProjectedRUPerSecond = rps * (1 - p.RUReduction)
		p.CurrentMonthlyUSD = b.Pricing.MonthlyUSD(p.CurrentRUPerSecond)
		p.ProjectedMonthlyUSD = b.Pricing.MonthlyUSD(p.ProjectedRUPerSecond)
		p.MonthlySavingsUSD = p.CurrentMonthlyUSD - p.ProjectedMonthlyUSD
	}
	return p
}
