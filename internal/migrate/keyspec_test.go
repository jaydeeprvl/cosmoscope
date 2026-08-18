package migrate

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
)

const kVertexDoc = `{
  "id": "user-1",
  "label": "user",
  "tenantId": "acme",
  "scanId": [{"id": "p1", "_value": "scan-42"}],
  "region": [{"id": "p2", "_value": "emea"}, {"id": "p3", "_value": "apac"}],
  "_rid": "abc", "_ts": 1710000000
}`

func decodeDoc(t *testing.T, raw string) *graphmodel.Doc {
	t.Helper()
	var d graphmodel.Doc
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return &d
}

func TestParseKeySpec(t *testing.T) {
	cases := []struct {
		name, spec, target string
		wantErr            bool
		wantComponents     []string
	}{
		{"single", "tenantId", "pk", false, []string{"tenantId"}},
		{"pair", "tenantId+scanId", "pk", false, []string{"tenantId", "scanId"}},
		{"empty spec", "", "pk", true, nil},
		{"whitespace spec", "   ", "pk", true, nil},
		{"empty component", "tenantId+", "pk", true, nil},
		{"leading empty component", "+tenantId", "pk", true, nil},
		{"empty target", "tenantId", "", true, nil},
	}
	for _, tc := range cases {
		k, err := ParseKeySpec(tc.spec, tc.target)
		if tc.wantErr {
			if err == nil {
				t.Errorf("%s: ParseKeySpec(%q, %q) succeeded, want error", tc.name, tc.spec, tc.target)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: ParseKeySpec(%q, %q) = %v, want success", tc.name, tc.spec, tc.target, err)
		}
		if len(k.Components) != len(tc.wantComponents) {
			t.Fatalf("%s: Components = %v, want %v", tc.name, k.Components, tc.wantComponents)
		}
		for i, c := range tc.wantComponents {
			if k.Components[i] != c {
				t.Errorf("%s: Components[%d] = %q, want %q", tc.name, i, k.Components[i], c)
			}
		}
		if k.TargetProp != tc.target {
			t.Errorf("%s: TargetProp = %q, want %q", tc.name, k.TargetProp, tc.target)
		}
	}
}

// Derive must agree exactly with graphmodel.CompositeKeyValue — the oracle candidate
// scoring itself is built on. That parity is the entire point of extracting the
// shared derived-key contract: if migration and scoring ever computed this
// differently, the EdgeLocality numbers measured during analysis would stop
// describing the data a migration actually produces.
func TestDeriveParity(t *testing.T) {
	d := decodeDoc(t, kVertexDoc)
	k, err := ParseKeySpec("tenantId+scanId", "pk")
	if err != nil {
		t.Fatalf("ParseKeySpec: %v", err)
	}
	got, err := k.Derive(d)
	if err != nil {
		t.Fatalf("Derive: %v", err)
	}

	want, ok := graphmodel.CompositeKeyValue([]string{"tenantId", "scanId"},
		map[string]string{"tenantId": "acme", "scanId": "scan-42"})
	if !ok {
		t.Fatal("oracle CompositeKeyValue reported not ok")
	}
	if got != want {
		t.Errorf("Derive = %q, want %q (oracle)", got, want)
	}
}

func TestDeriveSingleComponent(t *testing.T) {
	d := decodeDoc(t, kVertexDoc)
	k, err := ParseKeySpec("tenantId", "pk")
	if err != nil {
		t.Fatalf("ParseKeySpec: %v", err)
	}
	got, err := k.Derive(d)
	if err != nil {
		t.Fatalf("Derive: %v", err)
	}
	if got != "acme" {
		t.Errorf("Derive = %q, want acme", got)
	}
}

func TestDeriveMissingComponentNamesDocID(t *testing.T) {
	d := decodeDoc(t, kVertexDoc)
	k, _ := ParseKeySpec("tenantId+missingProp", "pk")
	_, err := k.Derive(d)
	if err == nil {
		t.Fatal("expected an error for a missing component")
	}
	if !strings.Contains(err.Error(), "user-1") {
		t.Errorf("error %q does not mention the document id", err)
	}
}

func TestDeriveMultiValuedComponentNamesDocID(t *testing.T) {
	d := decodeDoc(t, kVertexDoc)
	k, _ := ParseKeySpec("region", "pk")
	_, err := k.Derive(d)
	if err == nil {
		t.Fatal("expected an error for a multi-valued component")
	}
	if !strings.Contains(err.Error(), "user-1") {
		t.Errorf("error %q does not mention the document id", err)
	}
}

func TestKeySpecString(t *testing.T) {
	k, _ := ParseKeySpec("tenantId+scanId", "pk")
	if got, want := k.String(), "tenantId+scanId->pk"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
}

func TestKeySpecFromStringRoundTrips(t *testing.T) {
	cases := []string{"tenantId->pk", "tenantId+scanId->pk", "a+b+c->target"}
	for _, spec := range cases {
		k, err := KeySpecFromString(spec)
		if err != nil {
			t.Fatalf("KeySpecFromString(%q): %v", spec, err)
		}
		if got := k.String(); got != spec {
			t.Errorf("KeySpecFromString(%q).String() = %q, want %q", spec, got, spec)
		}
	}
}

func TestKeySpecFromStringRejectsMalformed(t *testing.T) {
	cases := []string{"", "tenantId", "tenantId-pk", "->pk", "tenantId->"}
	for _, spec := range cases {
		if _, err := KeySpecFromString(spec); err == nil {
			t.Errorf("KeySpecFromString(%q) succeeded, want error", spec)
		}
	}
}
