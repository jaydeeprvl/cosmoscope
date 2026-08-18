package graphmodel

import (
	"encoding/json"
	"testing"
)

// How Cosmos actually stores a Gremlin vertex: user properties wrapped in an
// {id, _value} envelope, partition key stored flat alongside them.
const vertexDoc = `{
  "id": "user-1",
  "label": "user",
  "tenantId": "acme",
  "email": [{"id": "p1", "_value": "marko@acme.test"}],
  "seats":  [{"id": "p2", "_value": 29}],
  "region": [{"id": "p3", "_value": "emea"}, {"id": "p4", "_value": "apac"}],
  "_rid": "abc", "_ts": 1710000000
}`

// An edge document lives in its source vertex's partition and records the target's.
const edgeDoc = `{
  "id": "e-1",
  "label": "member_of",
  "_isEdge": true,
  "_vertexId": "user-1",
  "_vertexLabel": "user",
  "tenantId": "acme",
  "_sink": "group-9",
  "_sinkLabel": "group",
  "_sinkPartition": "globex",
  "since": 2019
}`

func decode(t *testing.T, raw string) *Doc {
	t.Helper()
	var d Doc
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return &d
}

func TestVertexDecoding(t *testing.T) {
	d := decode(t, vertexDoc)

	if d.Edge() {
		t.Error("Edge() = true for a vertex document")
	}
	if d.ID != "user-1" || d.Label != "user" {
		t.Errorf("id/label = %q/%q, want user-1/user", d.ID, d.Label)
	}
}

func TestPropUnwrapsValueEnvelope(t *testing.T) {
	d := decode(t, vertexDoc)

	v, multi, ok := d.Prop("email")
	if !ok || multi || v != "marko@acme.test" {
		t.Errorf("Prop(email) = %q, multi=%v, ok=%v; want marko@acme.test/false/true", v, multi, ok)
	}

	// Numbers must come back comparable, without JSON quoting.
	v, _, ok = d.Prop("seats")
	if !ok || v != "29" {
		t.Errorf("Prop(seats) = %q, ok=%v; want 29/true", v, ok)
	}

	// The partition key is stored flat, not enveloped; it must decode the same way.
	v, _, ok = d.Prop("tenantId")
	if !ok || v != "acme" {
		t.Errorf("Prop(tenantId) = %q, ok=%v; want acme/true", v, ok)
	}

	// A multi-valued property cannot be a partition key, so it must be flagged.
	v, multi, ok = d.Prop("region")
	if !ok || !multi || v != "emea" {
		t.Errorf("Prop(region) = %q, multi=%v, ok=%v; want emea/true/true", v, multi, ok)
	}

	if _, _, ok := d.Prop("absent"); ok {
		t.Error("Prop(absent) reported ok for a property that is not there")
	}
}

func TestPropNamesExcludesSystemFields(t *testing.T) {
	d := decode(t, vertexDoc)
	got := map[string]bool{}
	for _, n := range d.PropNames() {
		got[n] = true
	}
	for _, want := range []string{"tenantId", "email", "seats", "region"} {
		if !got[want] {
			t.Errorf("PropNames missing %q", want)
		}
	}
	for _, unwanted := range []string{"id", "label", "_rid", "_ts"} {
		if got[unwanted] {
			t.Errorf("PropNames included system field %q", unwanted)
		}
	}
}

// This is the load-bearing case for the whole locality analysis: an edge whose sink
// partition differs from its own partition is a cross-partition edge.
func TestEdgeSinkPartition(t *testing.T) {
	d := decode(t, edgeDoc)

	if !d.Edge() {
		t.Fatal("Edge() = false for a document with _isEdge")
	}
	if d.VertexID != "user-1" || d.Sink != "group-9" {
		t.Errorf("endpoints = %q -> %q, want user-1 -> group-9", d.VertexID, d.Sink)
	}

	sink, ok := d.SinkPartitionValue()
	if !ok || sink != "globex" {
		t.Fatalf("SinkPartitionValue = %q, ok=%v; want globex/true", sink, ok)
	}
	own, _, ok := d.Prop("tenantId")
	if !ok {
		t.Fatal("edge document lost its own partition key")
	}
	if own == sink {
		t.Errorf("expected a cross-partition edge, got own=%q sink=%q", own, sink)
	}
}

func TestCompositeKeyValue(t *testing.T) {
	vals := map[string]string{"tenantId": "acme", "region": "emea"}

	if v, ok := CompositeKeyValue([]string{"tenantId", "region"}, vals); !ok || v != "acme|emea" {
		t.Errorf("CompositeKeyValue(pair) = %q/%v, want acme|emea/true", v, ok)
	}
	if v, ok := CompositeKeyValue([]string{"tenantId"}, vals); !ok || v != "acme" {
		t.Errorf("CompositeKeyValue(single) = %q/%v, want acme/true", v, ok)
	}
	if _, ok := CompositeKeyValue([]string{"tenantId", "missing"}, vals); ok {
		t.Error("CompositeKeyValue with a missing component reported ok")
	}
	if v, ok := CompositeKeyValue(nil, vals); !ok || v != "" {
		t.Errorf("CompositeKeyValue(empty components) = %q/%v, want \"\"/true", v, ok)
	}
	if _, ok := CompositeKeyValue([]string{"tenantId"}, nil); ok {
		t.Error("CompositeKeyValue against a nil value map reported ok")
	}
}

func TestIsSystemProp(t *testing.T) {
	for _, name := range []string{"id", "label", "_isEdge", "_sinkPartition", "_ts", "_anything"} {
		if !IsSystemProp(name) {
			t.Errorf("IsSystemProp(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"tenantId", "email", "region"} {
		if IsSystemProp(name) {
			t.Errorf("IsSystemProp(%q) = true, want false", name)
		}
	}
}
