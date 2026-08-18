package analyze

import (
	"encoding/json"
	"sort"
	"testing"

	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
)

// Real Cosmos vertex documents, in the same shape graphmodel_test.go's vertexDoc uses:
// user properties enveloped in [{"id":..,"_value":..}].
const vertexWithShadowProp = `{
  "id": "v1", "label": "user", "tenantId": "acme",
  "email":    [{"id": "p1", "_value": "MARKO@acme.test"}],
  "email_lc": [{"id": "p2", "_value": "marko@acme.test"}]
}`

const vertexWithoutShadowProp = `{
  "id": "v2", "label": "user", "tenantId": "acme",
  "email": [{"id": "p1", "_value": "shelby@acme.test"}]
}`

// shadowBasesIn is the piece of the vertex-sampling loop that detects shadow lowercase
// properties; drive it through real decoded vertex documents so the test exercises the
// same envelope-unwrapping path candidates.go relies on.
func TestShadowBasesInFixtureVertices(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
		want []string
	}{
		{"vertex carrying a name/name_lc pair", vertexWithShadowProp, []string{"email"}},
		{"vertex without a shadow pair", vertexWithoutShadowProp, nil},
	} {
		var doc graphmodel.Doc
		if err := json.Unmarshal([]byte(tc.raw), &doc); err != nil {
			t.Fatalf("%s: unmarshal: %v", tc.name, err)
		}
		vals := make(map[string]string)
		for _, name := range doc.PropNames() {
			if v, _, ok := doc.Prop(name); ok {
				vals[name] = v
			}
		}
		got := shadowBasesIn(vals)
		if !equalStrings(got, tc.want) {
			t.Errorf("%s: shadowBasesIn = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// extractWorkloadProps is the core of the recommended-policy build: get the has()/
// values()/hasLabel() extraction wrong and the "recommended" policy either omits a
// queried property (turning a cheap query into a full scan) or never narrows anything.
func TestExtractWorkloadProps(t *testing.T) {
	cases := []struct {
		name    string
		gremlin string
		want    []string
	}{
		{
			name:    "2-arg has, single quotes",
			gremlin: "g.V().has('itemid', 'acme|1')",
			want:    []string{"itemid"},
		},
		{
			name:    "2-arg has, double quotes",
			gremlin: `g.V().has("itemid", "acme|1")`,
			want:    []string{"itemid"},
		},
		{
			name:    "3-arg has: label, prop, value — prop is the second arg",
			gremlin: "g.V().has('user', 'tenantId', 'acme')",
			want:    []string{"tenantId"},
		},
		{
			name:    "3-arg has, double quotes",
			gremlin: `g.V().has("user", "tenantId", "acme")`,
			want:    []string{"tenantId"},
		},
		{
			name:    "hasLabel contributes the label pseudo-property",
			gremlin: "g.V().hasLabel('user')",
			want:    []string{"label"},
		},
		{
			name:    "values with multiple args contributes every arg",
			gremlin: "g.V().valueMap().values('a', 'b')",
			want:    []string{"a", "b"},
		},
		{
			name:    "single-arg values contributes the one arg",
			gremlin: "g.V().values('email')",
			want:    []string{"email"},
		},
		{
			name: "mixed has + hasLabel + values, deduplicated",
			gremlin: "g.V().has('itemid', 'x').hasLabel('user')." +
				"has('user', 'itemid', 'y').values('itemid')",
			want: []string{"itemid", "label"},
		},
		{
			name:    "no has/values/hasLabel calls",
			gremlin: "g.V().out('peer').count()",
			want:    nil,
		},
		{
			name:    "empty gremlin",
			gremlin: "",
			want:    nil,
		},
	}
	for _, tc := range cases {
		set := make(map[string]bool)
		extractWorkloadProps(tc.gremlin, set)
		got := make([]string, 0, len(set))
		for p := range set {
			got = append(got, p)
		}
		sort.Strings(got)
		if !equalStrings(got, tc.want) {
			t.Errorf("%s: extractWorkloadProps(%q) = %v, want %v", tc.name, tc.gremlin, got, tc.want)
		}
	}
}

func TestWorkloadProps(t *testing.T) {
	wl := &WorkloadReport{Queries: []QueryReport{
		{Gremlin: "g.V().has('itemid', 'x').hasLabel('user')"},
		{Gremlin: "g.V().values('email', 'region')"},
	}}
	got := workloadProps(wl)
	want := []string{"email", "itemid", "label", "region"}
	if !equalStrings(got, want) {
		t.Errorf("workloadProps = %v, want %v", got, want)
	}

	if got := workloadProps(&WorkloadReport{}); got != nil {
		t.Errorf("workloadProps on an empty workload = %v, want nil", got)
	}
}

func TestIndexesEverything(t *testing.T) {
	cases := []struct {
		name  string
		facts cosmosql.ContainerFacts
		want  bool
	}{
		{"default policy: /* with no excludes", cosmosql.ContainerFacts{IndexedPaths: []string{"/*"}}, true},
		{
			"default policy: /* with only the system _etag excluded",
			cosmosql.ContainerFacts{IndexedPaths: []string{"/*"}, ExcludedPaths: []string{`/"_etag"/?`}},
			true,
		},
		{
			"pruned: /* with several excludes",
			cosmosql.ContainerFacts{IndexedPaths: []string{"/*"}, ExcludedPaths: []string{"/a/?", "/b/?"}},
			false,
		},
		{"no wildcard include", cosmosql.ContainerFacts{IndexedPaths: []string{"/tenantId/?"}}, false},
		{"no facts at all", cosmosql.ContainerFacts{}, false},
	}
	for _, tc := range cases {
		if got := indexesEverything(&tc.facts); got != tc.want {
			t.Errorf("%s: indexesEverything = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// The recommended policy is meant to be pasted straight into a container's indexing
// policy, so its shape has to match what Cosmos accepts and its path list has to be
// complete without duplicating the "label" path when hasLabel() already contributed it.
func TestRecommendedPolicyShape(t *testing.T) {
	raw := recommendedPolicy("tenantId", []string{"itemid", "label"})

	var pol struct {
		IndexingMode  string `json:"indexingMode"`
		Automatic     bool   `json:"automatic"`
		IncludedPaths []struct {
			Path string `json:"path"`
		} `json:"includedPaths"`
		ExcludedPaths []struct {
			Path string `json:"path"`
		} `json:"excludedPaths"`
	}
	if err := json.Unmarshal(raw, &pol); err != nil {
		t.Fatalf("recommended policy did not unmarshal: %v\n%s", err, raw)
	}

	if pol.IndexingMode != "consistent" || !pol.Automatic {
		t.Errorf("mode/automatic = %q/%v, want consistent/true", pol.IndexingMode, pol.Automatic)
	}
	if len(pol.ExcludedPaths) != 1 || pol.ExcludedPaths[0].Path != "/*" {
		t.Errorf("excludedPaths = %+v, want a single /* entry", pol.ExcludedPaths)
	}

	want := []string{
		"/tenantId/?", "/label/?", "/_isEdge/?", "/_sink/?", "/_vertexId/?", "/_sinkPartition/?", "/itemid/?",
	}
	got := map[string]bool{}
	for _, p := range pol.IncludedPaths {
		got[p.Path] = true
	}
	for _, path := range want {
		if !got[path] {
			t.Errorf("includedPaths missing %q; got %+v", path, pol.IncludedPaths)
		}
	}
	// "label" appears both as a fixed system path and as a workload prop (from
	// hasLabel()); it must be de-duplicated rather than listed twice.
	if len(pol.IncludedPaths) != len(want) {
		t.Errorf("includedPaths has %d entries, want %d (deduplicated): %+v",
			len(pol.IncludedPaths), len(want), pol.IncludedPaths)
	}
}

func TestRecommendedPolicyNestedPartitionKey(t *testing.T) {
	raw := recommendedPolicy("meta.tenantId", nil)
	var pol struct {
		IncludedPaths []struct {
			Path string `json:"path"`
		} `json:"includedPaths"`
	}
	if err := json.Unmarshal(raw, &pol); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(pol.IncludedPaths) == 0 || pol.IncludedPaths[0].Path != "/meta/tenantId/?" {
		t.Errorf("nested partition key path = %+v, want first entry /meta/tenantId/?", pol.IncludedPaths)
	}
}

func TestBuildIndexAdvice(t *testing.T) {
	if adv := BuildIndexAdvice(nil, nil, nil); adv != nil {
		t.Errorf("BuildIndexAdvice(nil facts) = %+v, want nil", adv)
	}

	facts := &cosmosql.ContainerFacts{IndexingMode: "Consistent", IndexedPaths: []string{"/*"}}
	adv := BuildIndexAdvice(facts, nil, nil)
	if adv == nil {
		t.Fatal("BuildIndexAdvice returned nil for non-nil facts")
	}
	if !adv.IndexesEverything {
		t.Error("IndexesEverything = false, want true")
	}
	if adv.Recommended != nil {
		t.Errorf("Recommended = %s, want nil without a partition key property", adv.Recommended)
	}

	facts.PartitionKeyProperty = "tenantId"
	cand := &CandidateReport{ShadowProps: []ShadowProp{{Base: "email", Shadow: "email_lc", Count: 3}}}
	wl := &WorkloadReport{Queries: []QueryReport{{Gremlin: "g.V().has('tenantId', 'acme')"}}}

	adv = BuildIndexAdvice(facts, cand, wl)
	if len(adv.ShadowProps) != 1 || adv.ShadowProps[0].Base != "email" {
		t.Errorf("ShadowProps = %+v, want [{email email_lc 3}]", adv.ShadowProps)
	}
	if !equalStrings(adv.WorkloadProps, []string{"tenantId"}) {
		t.Errorf("WorkloadProps = %v, want [tenantId]", adv.WorkloadProps)
	}
	if len(adv.Recommended) == 0 {
		t.Error("Recommended should be populated once a partition key property is set")
	}
}

func TestShadowBasesIn(t *testing.T) {
	vals := map[string]string{
		"email":     "MARKO@acme.test",
		"email_lc":  "marko@acme.test",
		"name":      "Marko",
		"region_lc": "emea", // no matching "region" base — must not be reported
	}
	got := shadowBasesIn(vals)
	if !equalStrings(got, []string{"email"}) {
		t.Errorf("shadowBasesIn = %v, want [email]", got)
	}

	if got := shadowBasesIn(map[string]string{"name": "Marko"}); got != nil {
		t.Errorf("shadowBasesIn on a vertex with no shadow pair = %v, want nil", got)
	}

	// A bare "_lc" property (empty base) must not be reported as its own shadow pair.
	if got := shadowBasesIn(map[string]string{"_lc": "x"}); got != nil {
		t.Errorf("shadowBasesIn with an empty base = %v, want nil", got)
	}
}
