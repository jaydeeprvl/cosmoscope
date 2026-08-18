package migrate

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
)

// Mirrors graphmodel_test.go's vertexDoc/edgeDoc style: enveloped user properties, the
// partition key and edge properties stored flat, and a "_lc" shadow property of the
// kind an app writes for case-insensitive lookups.
const tVertexDoc = `{
  "id": "user-1",
  "label": "user",
  "itemid": "old-pk-1",
  "tenantId": [{"id": "p1", "_value": "acme"}],
  "scanId": [{"id": "p2", "_value": "scan-42"}],
  "name": [{"id": "p3", "_value": "Marko"}],
  "name_lc": [{"id": "p4", "_value": "marko"}],
  "_rid": "abc", "_self": "self-link", "_etag": "e1", "_attachments": "att", "_ts": 1710000000
}`

// A cross-partition edge: its own key (acme|scan-42) differs from its sink's
// (acme|scan-9), and it carries a flat "scanId" user property alongside the system
// fields, to exercise that suffix-dropping never touches the system ones.
const tEdgeDoc = `{
  "id": "e-1",
  "label": "member_of",
  "_isEdge": true,
  "_vertexId": "user-1",
  "_vertexLabel": "user",
  "itemid": "old-pk-1",
  "scanId": "s-99",
  "_sink": "group-9",
  "_sinkLabel": "group",
  "_sinkPartition": "old-pk-9",
  "since": 2019,
  "_rid": "xyz", "_self": "self-2", "_etag": "e2", "_attachments": "att2", "_ts": 1710000001
}`

func decodeT(t *testing.T, raw string) *graphmodel.Doc {
	t.Helper()
	var d graphmodel.Doc
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return &d
}

func mustKeySpec(t *testing.T, spec, target string) KeySpec {
	t.Helper()
	k, err := ParseKeySpec(spec, target)
	if err != nil {
		t.Fatalf("ParseKeySpec(%q, %q): %v", spec, target, err)
	}
	return k
}

func decodeOut(t *testing.T, b []byte) map[string]json.RawMessage {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("unmarshal transformed doc: %v\n%s", err, b)
	}
	return m
}

func flatString(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatalf("value is not a flat JSON string: %s: %v", raw, err)
	}
	return s
}

func TestTransformVertexStripsServerProps(t *testing.T) {
	d := decodeT(t, tVertexDoc)
	opt := TransformOptions{Key: mustKeySpec(t, "tenantId+scanId", "pk"), SourcePKProp: "itemid"}
	out, err := TransformVertex(d, opt)
	if err != nil {
		t.Fatalf("TransformVertex: %v", err)
	}
	m := decodeOut(t, out.Doc)
	for _, k := range []string{"_rid", "_self", "_etag", "_attachments", "_ts"} {
		if _, ok := m[k]; ok {
			t.Errorf("server prop %q not stripped", k)
		}
	}
}

func TestTransformVertexNewKeyFlatAndCorrect(t *testing.T) {
	d := decodeT(t, tVertexDoc)
	opt := TransformOptions{Key: mustKeySpec(t, "tenantId+scanId", "pk"), SourcePKProp: "itemid"}
	out, err := TransformVertex(d, opt)
	if err != nil {
		t.Fatalf("TransformVertex: %v", err)
	}
	if out.NewKey != "acme|scan-42" {
		t.Errorf("NewKey = %q, want acme|scan-42", out.NewKey)
	}
	m := decodeOut(t, out.Doc)
	raw, ok := m["pk"]
	if !ok {
		t.Fatal("pk missing from transformed vertex")
	}
	if got := flatString(t, raw); got != "acme|scan-42" {
		t.Errorf("pk = %q, want acme|scan-42", got)
	}
}

// Enveloped properties that are not the migration's key components must pass through
// exactly as they were: same envelope id, same value, untouched.
func TestTransformVertexEnvelopesUntouched(t *testing.T) {
	d := decodeT(t, tVertexDoc)
	opt := TransformOptions{Key: mustKeySpec(t, "tenantId+scanId", "pk"), SourcePKProp: "itemid"}
	out, err := TransformVertex(d, opt)
	if err != nil {
		t.Fatalf("TransformVertex: %v", err)
	}
	m := decodeOut(t, out.Doc)
	for _, prop := range []string{"tenantId", "scanId", "name", "name_lc"} {
		gotRaw, ok := m[prop]
		if !ok {
			t.Fatalf("%s missing from transformed output", prop)
		}
		var want, got any
		if err := json.Unmarshal(d.Raw[prop], &want); err != nil {
			t.Fatalf("unmarshal source %s: %v", prop, err)
		}
		if err := json.Unmarshal(gotRaw, &got); err != nil {
			t.Fatalf("unmarshal output %s: %v", prop, err)
		}
		if !reflect.DeepEqual(want, got) {
			t.Errorf("%s changed: got %v, want %v", prop, got, want)
		}
	}
}

func TestTransformVertexDropsSuffixOnlyWhenConfigured(t *testing.T) {
	d := decodeT(t, tVertexDoc)
	base := TransformOptions{Key: mustKeySpec(t, "tenantId+scanId", "pk"), SourcePKProp: "itemid"}

	out, err := TransformVertex(d, base)
	if err != nil {
		t.Fatalf("TransformVertex: %v", err)
	}
	if _, ok := decodeOut(t, out.Doc)["name_lc"]; !ok {
		t.Error("name_lc dropped even though DropPropSuffixes was not set")
	}

	withDrop := base
	withDrop.DropPropSuffixes = []string{"_lc"}
	out2, err := TransformVertex(d, withDrop)
	if err != nil {
		t.Fatalf("TransformVertex: %v", err)
	}
	m2 := decodeOut(t, out2.Doc)
	if _, ok := m2["name_lc"]; ok {
		t.Error("name_lc not dropped with DropPropSuffixes=[_lc]")
	}
	if _, ok := m2["name"]; !ok {
		t.Error("name incorrectly dropped alongside name_lc")
	}
}

func TestTransformNeverDropsSystemPropsBySuffix(t *testing.T) {
	d := decodeT(t, tEdgeDoc)
	opt := TransformOptions{
		Key: mustKeySpec(t, "tenantId+scanId", "pk"), SourcePKProp: "itemid",
		DropPropSuffixes: []string{"Id"}, // matches "_vertexId" as well as "scanId"
	}
	out, err := TransformEdge(d, "acme|scan-42", "acme|scan-9", opt)
	if err != nil {
		t.Fatalf("TransformEdge: %v", err)
	}
	m := decodeOut(t, out)
	if _, ok := m["_vertexId"]; !ok {
		t.Error("_vertexId (system prop) was dropped by a suffix match — system props must never be dropped this way")
	}
	if _, ok := m["scanId"]; ok {
		t.Error("scanId (user prop) was not dropped despite matching DropPropSuffixes")
	}
}

func TestTransformOldKeyKeptByDefault(t *testing.T) {
	d := decodeT(t, tVertexDoc)
	opt := TransformOptions{Key: mustKeySpec(t, "tenantId+scanId", "pk"), SourcePKProp: "itemid"}
	out, err := TransformVertex(d, opt)
	if err != nil {
		t.Fatalf("TransformVertex: %v", err)
	}
	m := decodeOut(t, out.Doc)
	if raw, ok := m["itemid"]; !ok || flatString(t, raw) != "old-pk-1" {
		t.Errorf("old key itemid = %v, ok=%v; want old-pk-1/true (DropOldKey was false)", raw, ok)
	}
}

func TestTransformOldKeyDroppedWhenConfigured(t *testing.T) {
	d := decodeT(t, tVertexDoc)
	opt := TransformOptions{Key: mustKeySpec(t, "tenantId+scanId", "pk"), SourcePKProp: "itemid", DropOldKey: true}
	out, err := TransformVertex(d, opt)
	if err != nil {
		t.Fatalf("TransformVertex: %v", err)
	}
	if _, ok := decodeOut(t, out.Doc)["itemid"]; ok {
		t.Error("old key itemid not dropped with DropOldKey=true")
	}
}

// When the source PK property and the new key's target property are the same name,
// there is nothing to "drop" — the new value simply overwrites the old one in place.
func TestTransformOldKeyOverwriteWhenSameAsTarget(t *testing.T) {
	d := decodeT(t, tVertexDoc)
	opt := TransformOptions{Key: mustKeySpec(t, "tenantId+scanId", "itemid"), SourcePKProp: "itemid", DropOldKey: true}
	out, err := TransformVertex(d, opt)
	if err != nil {
		t.Fatalf("TransformVertex: %v", err)
	}
	m := decodeOut(t, out.Doc)
	raw, ok := m["itemid"]
	if !ok {
		t.Fatal("itemid missing entirely; expected it to be overwritten, not dropped")
	}
	if got := flatString(t, raw); got != out.NewKey {
		t.Errorf("itemid = %q, want overwritten new key %q", got, out.NewKey)
	}
}

func TestTransformEdgeRewritesSinkPartitionAndPreservesIdentity(t *testing.T) {
	d := decodeT(t, tEdgeDoc)
	opt := TransformOptions{Key: mustKeySpec(t, "tenantId+scanId", "pk"), SourcePKProp: "itemid"}
	out, err := TransformEdge(d, "acme|scan-42", "acme|scan-9", opt)
	if err != nil {
		t.Fatalf("TransformEdge: %v", err)
	}
	m := decodeOut(t, out)

	for _, k := range []string{"_rid", "_self", "_etag", "_attachments", "_ts"} {
		if _, ok := m[k]; ok {
			t.Errorf("server prop %q not stripped from edge", k)
		}
	}

	identity := map[string]string{
		"id": "e-1", "label": "member_of", "_vertexId": "user-1",
		"_sink": "group-9", "_sinkLabel": "group", "_vertexLabel": "user",
	}
	for k, want := range identity {
		raw, ok := m[k]
		if !ok {
			t.Fatalf("identity field %q missing from transformed edge", k)
		}
		if got := flatString(t, raw); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
	var isEdge bool
	if err := json.Unmarshal(m["_isEdge"], &isEdge); err != nil || !isEdge {
		t.Errorf("_isEdge = %v (err %v), want true", isEdge, err)
	}

	if got := flatString(t, m["pk"]); got != "acme|scan-42" {
		t.Errorf("pk = %q, want acme|scan-42", got)
	}
	sinkPart := flatString(t, m["_sinkPartition"])
	if sinkPart != "acme|scan-9" {
		t.Errorf("_sinkPartition = %q, want acme|scan-9", sinkPart)
	}
	if flatString(t, m["pk"]) == sinkPart {
		t.Error("expected a cross-partition edge (own key != sink partition) for this fixture")
	}
}

func TestTransformEdgeOldKeyDropRespected(t *testing.T) {
	d := decodeT(t, tEdgeDoc)
	opt := TransformOptions{Key: mustKeySpec(t, "tenantId+scanId", "pk"), SourcePKProp: "itemid", DropOldKey: true}
	out, err := TransformEdge(d, "acme|scan-42", "acme|scan-9", opt)
	if err != nil {
		t.Fatalf("TransformEdge: %v", err)
	}
	if _, ok := decodeOut(t, out)["itemid"]; ok {
		t.Error("old key itemid not dropped from edge with DropOldKey=true")
	}
}
