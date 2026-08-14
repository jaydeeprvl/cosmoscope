package gremlinx

import (
	"encoding/json"
	"testing"

	gremlingo "github.com/apache/tinkerpop/gremlin-go/v3/driver"
)

// A real Cosmos executionProfile() payload for a two-hop traversal, with the second
// hop fanning out across three partitions.
const samplePlan = `[{
  "gremlin": "g.V('acme-1').out('member_of').executionProfile()",
  "totalTime": 34,
  "metrics": [
    {"name": "GetVertices", "time": 8,
     "annotations": {"percentTime": 23.5},
     "counts": {"resultCount": 1},
     "storeOps": [{"fanoutFactor": 1, "count": 1, "size": 589, "time": 7.2}]},
    {"name": "GetEdges", "time": 21,
     "annotations": {"percentTime": 61.8},
     "counts": {"resultCount": 42},
     "storeOps": [{"fanoutFactor": 3, "count": 900, "size": 41000, "time": 20.1}]},
    {"name": "ProjectOperator", "time": 5,
     "annotations": {"percentTime": 14.7},
     "counts": {"resultCount": 42},
     "storeOps": []}
  ]}]`

func planFrom(t *testing.T, raw string) *Plan {
	t.Helper()
	var v any
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		t.Fatalf("fixture is not valid JSON: %v", err)
	}
	plan, err := parsePlan([]*gremlingo.Result{{Data: v}})
	if err != nil {
		t.Fatalf("parsePlan: %v", err)
	}
	return plan
}

func TestParsePlan(t *testing.T) {
	plan := planFrom(t, samplePlan)

	if got, want := len(plan.Steps), 3; got != want {
		t.Fatalf("steps = %d, want %d", got, want)
	}
	if got, want := plan.TotalTime, 34.0; got != want {
		t.Errorf("TotalTime = %v, want %v", got, want)
	}
	if got, want := plan.Steps[1].Name, "GetEdges"; got != want {
		t.Errorf("step 1 name = %q, want %q", got, want)
	}
	if got, want := plan.Steps[1].PercentTime, 61.8; got != want {
		t.Errorf("step 1 percentTime = %v, want %v", got, want)
	}
	if got, want := plan.Steps[1].StoreOps[0].FanoutFactor, 3.0; got != want {
		t.Errorf("step 1 fanout = %v, want %v", got, want)
	}
}

func TestPlanDerivedSignals(t *testing.T) {
	plan := planFrom(t, samplePlan)

	if got, want := plan.MaxFanout(), 3.0; got != want {
		t.Errorf("MaxFanout = %v, want %v", got, want)
	}
	if !plan.CrossPartition() {
		t.Error("CrossPartition = false, want true for a fanout of 3")
	}
	if got, want := plan.DocsScanned(), 901.0; got != want {
		t.Errorf("DocsScanned = %v, want %v", got, want)
	}
	if got, want := plan.ResultsReturned(), 42.0; got != want {
		t.Errorf("ResultsReturned = %v, want %v", got, want)
	}
	// 42 results out of 901 documents read: heavy over-scan.
	if got := plan.Selectivity(); got < 0.046 || got > 0.047 {
		t.Errorf("Selectivity = %v, want ~0.0466", got)
	}

	fan := plan.FanoutSteps()
	if len(fan) != 1 || fan[0].Name != "GetEdges" {
		t.Errorf("FanoutSteps = %v, want just GetEdges", fan)
	}
	slowest, ok := plan.SlowestStep()
	if !ok || slowest.Name != "GetEdges" {
		t.Errorf("SlowestStep = %v (%v), want GetEdges", slowest.Name, ok)
	}
}

// The driver may hand back GraphSON maps keyed by interface{} rather than string, and
// may or may not wrap the plan in a list. Both must parse identically.
func TestParsePlanAcceptsInterfaceKeyedMaps(t *testing.T) {
	raw := map[any]any{
		"gremlin":   "g.V().executionProfile()",
		"totalTime": 12,
		"metrics": []any{
			map[any]any{
				"name":        "GetVertices",
				"time":        12,
				"annotations": map[any]any{"percentTime": 100},
				"counts":      map[any]any{"resultCount": 7},
				"storeOps":    []any{map[any]any{"fanoutFactor": 6, "count": 7, "size": 1200, "time": 11}},
			},
		},
	}
	plan, err := parsePlan([]*gremlingo.Result{{Data: raw}})
	if err != nil {
		t.Fatalf("parsePlan: %v", err)
	}
	if got, want := plan.MaxFanout(), 6.0; got != want {
		t.Errorf("MaxFanout = %v, want %v", got, want)
	}
	if got, want := plan.Steps[0].ResultCount, 7.0; got != want {
		t.Errorf("ResultCount = %v, want %v", got, want)
	}
}

func TestParsePlanRejectsGarbage(t *testing.T) {
	if _, err := parsePlan(nil); err == nil {
		t.Error("parsePlan(nil) succeeded, want an error")
	}
	if _, err := parsePlan([]*gremlingo.Result{{Data: "not a plan"}}); err == nil {
		t.Error("parsePlan(string) succeeded, want an error")
	}
}

func TestWithExecutionProfile(t *testing.T) {
	cases := map[string]string{
		"g.V().count()":                  "g.V().count().executionProfile()",
		"  g.V().count();  ":             "g.V().count().executionProfile()",
		"g.V().executionProfile()":       "g.V().executionProfile()",
		"g.V().hasLabel('user').count()": "g.V().hasLabel('user').count().executionProfile()",
	}
	for in, want := range cases {
		if got := withExecutionProfile(in); got != want {
			t.Errorf("withExecutionProfile(%q) = %q, want %q", in, got, want)
		}
	}
}

// Cosmos returns RU as a header-style attribute whose Go type varies by serializer,
// and some server builds nest the headers one level down.
func TestParseCharge(t *testing.T) {
	flat := parseCharge(map[string]any{
		"x-ms-total-request-charge": 41.75,
		"x-ms-total-server-time-ms": "18.2",
		"x-ms-status-code":          200,
		"x-ms-activity-id":          "abc-123",
	})
	if got, want := flat.TotalRU, 41.75; got != want {
		t.Errorf("TotalRU = %v, want %v", got, want)
	}
	if got, want := flat.ServerTimeMS, 18.2; got != want {
		t.Errorf("ServerTimeMS = %v, want %v", got, want)
	}
	if flat.Throttled() {
		t.Error("Throttled = true on a 200 response")
	}

	nested := parseCharge(map[string]any{
		"attributes": map[string]any{
			"x-ms-request-charge": "7.5",
			"x-ms-status-code":    429,
			"x-ms-retry-after-ms": 120,
		},
	})
	if got, want := nested.TotalRU, 7.5; got != want {
		t.Errorf("nested TotalRU = %v, want %v", got, want)
	}
	if !nested.Throttled() {
		t.Error("Throttled = false on a 429 response")
	}
}
