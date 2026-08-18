package analyze

import (
	"encoding/json"
	"regexp"
	"sort"
	"strings"

	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
)

// IndexAdvice is the indexing-policy read of a container: whether it indexes
// everything by default, which properties are actually queried by the workload, and a
// ready-to-apply include-list policy built from that.
type IndexAdvice struct {
	Mode string `json:"mode"`
	// IndexesEverything is true when the policy includes "/*" with essentially nothing
	// carved out — the Cosmos default, and the usual source of avoidable write RU.
	IndexesEverything bool `json:"indexesEverything"`

	ShadowProps   []ShadowProp `json:"shadowProps,omitempty"`
	WorkloadProps []string     `json:"workloadProps,omitempty"`

	// Recommended is a ready-to-apply indexingPolicy JSON document: the partition key,
	// the Gremlin system paths, and every property the workload actually filters or
	// projects on.
	Recommended json.RawMessage `json:"recommendedPolicy,omitempty"`
}

// ShadowProp is a base/lowercase property pair found together on sampled vertices —
// e.g. "email" and "email_lc" — which is the signature of an application writing a
// case-folded duplicate instead of relying on a query-time transform.
type ShadowProp struct {
	Base   string `json:"base"`
	Shadow string `json:"shadow"`
	Count  int    `json:"count"`
}

// indexesEverything reports whether the indexing policy is the Cosmos default: include
// everything ("/*") with nothing, or almost nothing, carved out. That default is the
// common source of avoidable write RU on write-heavy containers.
//
// This mirrors report.indexesEverything; the two packages cannot share the helper
// without an import cycle (report already imports analyze), so the heuristic is kept
// deliberately tiny and duplicated rather than factored into a third package.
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

// BuildIndexAdvice assembles the indexing read from whatever reports are available.
// facts is required; cand and wl may be nil.
func BuildIndexAdvice(facts *cosmosql.ContainerFacts, cand *CandidateReport, wl *WorkloadReport) *IndexAdvice {
	if facts == nil {
		return nil
	}
	adv := &IndexAdvice{
		Mode:              facts.IndexingMode,
		IndexesEverything: indexesEverything(facts),
	}
	if cand != nil {
		adv.ShadowProps = cand.ShadowProps
	}
	if wl != nil {
		adv.WorkloadProps = workloadProps(wl)
	}
	if facts.PartitionKeyProperty != "" {
		adv.Recommended = recommendedPolicy(facts.PartitionKeyProperty, adv.WorkloadProps)
	}
	return adv
}

var (
	// reHas/reValues/reHasLabel deliberately match only a flat, paren-free argument
	// list: has('prop', 'value') and values('a','b') are the shapes cosmoscope's own
	// workload files use (see workloads/prod.yaml). A predicate wrapping another call,
	// e.g. has('propId', gt(5)), will not match — that argument is not a property name
	// anyway, so under-matching here is the safe failure mode.
	reHas      = regexp.MustCompile(`\bhas\(([^()]*)\)`)
	reValues   = regexp.MustCompile(`\bvalues\(([^()]*)\)`)
	reHasLabel = regexp.MustCompile(`\bhasLabel\(`)
	reQuoted   = regexp.MustCompile(`'([^']*)'|"([^"]*)"`)
)

// workloadProps extracts, deduplicates and sorts every property name referenced by
// has()/values()/hasLabel() across every query's Gremlin text.
func workloadProps(wl *WorkloadReport) []string {
	set := make(map[string]bool)
	for _, q := range wl.Queries {
		extractWorkloadProps(q.Gremlin, set)
	}
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for p := range set {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func extractWorkloadProps(gremlin string, set map[string]bool) {
	for _, m := range reHas.FindAllStringSubmatch(gremlin, -1) {
		args := quotedArgs(m[1])
		switch len(args) {
		case 0:
			continue
		case 1:
			// has('itemid', <non-literal value>) — the value didn't match a quoted
			// literal, but the property name did.
			set[args[0]] = true
		case 2:
			// 2-arg form: has(prop, value).
			set[args[0]] = true
		default:
			// 3+-arg form: has(label, prop, value, ...) — the label is first.
			set[args[1]] = true
		}
	}
	for _, m := range reValues.FindAllStringSubmatch(gremlin, -1) {
		for _, a := range quotedArgs(m[1]) {
			set[a] = true
		}
	}
	if reHasLabel.MatchString(gremlin) {
		set["label"] = true
	}
}

// quotedArgs returns every single- or double-quoted string literal in a comma-separated
// argument list, in order.
func quotedArgs(raw string) []string {
	matches := reQuoted.FindAllStringSubmatch(raw, -1)
	if len(matches) == 0 {
		return nil
	}
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		if strings.HasPrefix(m[0], "'") {
			out = append(out, m[1])
		} else {
			out = append(out, m[2])
		}
	}
	return out
}

// recommendedIndexPath is one entry of an indexingPolicy includedPaths/excludedPaths
// list — the shape the Cosmos SDK and portal both accept.
type recommendedIndexPath struct {
	Path string `json:"path"`
}

// recommendedIndexingPolicy is a minimal, ready-to-apply Cosmos indexingPolicy: index
// nothing by default, then include only the paths a Gremlin traversal actually needs.
type recommendedIndexingPolicy struct {
	IndexingMode  string                 `json:"indexingMode"`
	Automatic     bool                   `json:"automatic"`
	IncludedPaths []recommendedIndexPath `json:"includedPaths"`
	ExcludedPaths []recommendedIndexPath `json:"excludedPaths"`
}

// recommendedPolicy builds an include-list indexing policy covering the partition key,
// the Gremlin system paths every traversal depends on (see
// docs/tuning/indexing-policy.README.md for why each one is load-bearing), and every
// property the workload was observed to filter or project on.
func recommendedPolicy(pkProp string, workloadProps []string) json.RawMessage {
	seen := make(map[string]bool)
	var paths []recommendedIndexPath
	add := func(prop string) {
		p := pathify(prop)
		if seen[p] {
			return
		}
		seen[p] = true
		paths = append(paths, recommendedIndexPath{Path: p})
	}

	add(pkProp)
	for _, sys := range []string{"label", "_isEdge", "_sink", "_vertexId", "_sinkPartition"} {
		add(sys)
	}
	for _, p := range workloadProps {
		add(p)
	}

	pol := recommendedIndexingPolicy{
		IndexingMode:  "consistent",
		Automatic:     true,
		IncludedPaths: paths,
		ExcludedPaths: []recommendedIndexPath{{Path: "/*"}},
	}
	b, err := json.Marshal(pol)
	if err != nil {
		return nil
	}
	return json.RawMessage(b)
}

// pathify turns a dotted property name ("meta.tenantId") into a Cosmos index path
// ("/meta/tenantId/?"), matching how nested partition key properties are addressed.
func pathify(prop string) string {
	var b strings.Builder
	for _, seg := range strings.Split(prop, ".") {
		if seg == "" {
			continue
		}
		b.WriteByte('/')
		b.WriteString(seg)
	}
	b.WriteString("/?")
	return b.String()
}
