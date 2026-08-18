package migrate

import (
	"strings"
	"testing"
)

func TestDiffLabelCountsMatchingSides(t *testing.T) {
	src := []LabelCount{{Label: "user", N: 10}, {Label: "group", N: 3}}
	dst := []LabelCount{{Label: "user", N: 10}, {Label: "group", N: 3}}
	diffs := DiffLabelCounts(src, dst)
	if len(diffs) != 2 {
		t.Fatalf("len(diffs) = %d, want 2", len(diffs))
	}
	for _, d := range diffs {
		if d.Delta != 0 {
			t.Errorf("label %s: Delta = %d, want 0", d.Label, d.Delta)
		}
	}
	if TotalDelta(diffs) != 0 {
		t.Errorf("TotalDelta = %d, want 0", TotalDelta(diffs))
	}
}

func TestDiffLabelCountsMismatchAndLabelOnlyOnOneSide(t *testing.T) {
	src := []LabelCount{{Label: "user", N: 10}, {Label: "orphan", N: 2}}
	dst := []LabelCount{{Label: "user", N: 8}}
	diffs := DiffLabelCounts(src, dst)

	byLabel := map[string]CountDiff{}
	for _, d := range diffs {
		byLabel[d.Label] = d
	}
	if len(diffs) != 2 {
		t.Fatalf("len(diffs) = %d, want 2 (user, orphan)", len(diffs))
	}
	if got := byLabel["user"]; got.Source != 10 || got.Dest != 8 || got.Delta != 2 {
		t.Errorf("user diff = %+v, want Source=10 Dest=8 Delta=2", got)
	}
	if got := byLabel["orphan"]; got.Source != 2 || got.Dest != 0 || got.Delta != 2 {
		t.Errorf("orphan diff = %+v, want Source=2 Dest=0 Delta=2", got)
	}
	if got, want := TotalDelta(diffs), int64(4); got != want {
		t.Errorf("TotalDelta = %d, want %d", got, want)
	}
}

func TestDiffLabelCountsIsSortedByLabel(t *testing.T) {
	src := []LabelCount{{Label: "zebra", N: 1}, {Label: "apple", N: 1}, {Label: "mango", N: 1}}
	diffs := DiffLabelCounts(src, nil)
	for i := 1; i < len(diffs); i++ {
		if diffs[i-1].Label > diffs[i].Label {
			t.Errorf("diffs not sorted: %v", diffs)
			break
		}
	}
}

func TestCompareAgainstDestEqualIgnoresServerPropsAndKeyOrder(t *testing.T) {
	want := []byte(`{"id":"u1","label":"user","tenantId":"acme"}`)
	// Different key order, plus server props that must be stripped before comparing.
	got := []byte(`{"_rid":"abc","tenantId":"acme","_etag":"\"x\"","label":"user","id":"u1","_ts":123}`)
	eq, detail, err := CompareAgainstDest(want, got)
	if err != nil {
		t.Fatalf("CompareAgainstDest: %v", err)
	}
	if !eq {
		t.Errorf("eq = false, want true; detail = %q", detail)
	}
}

func TestCompareAgainstDestDetectsMissingField(t *testing.T) {
	want := []byte(`{"id":"u1","tenantId":"acme"}`)
	got := []byte(`{"id":"u1"}`)
	eq, detail, err := CompareAgainstDest(want, got)
	if err != nil {
		t.Fatalf("CompareAgainstDest: %v", err)
	}
	if eq {
		t.Fatal("eq = true, want false (tenantId missing in destination)")
	}
	if !strings.Contains(detail, "tenantId") {
		t.Errorf("detail = %q, want it to mention tenantId", detail)
	}
}

func TestCompareAgainstDestDetectsValueMismatch(t *testing.T) {
	want := []byte(`{"id":"u1","tenantId":"acme"}`)
	got := []byte(`{"id":"u1","tenantId":"globex"}`)
	eq, detail, err := CompareAgainstDest(want, got)
	if err != nil {
		t.Fatalf("CompareAgainstDest: %v", err)
	}
	if eq {
		t.Fatal("eq = true, want false (tenantId values differ)")
	}
	if !strings.Contains(detail, "tenantId") {
		t.Errorf("detail = %q, want it to mention tenantId", detail)
	}
}

func TestCheckReportOK(t *testing.T) {
	cases := []struct {
		name string
		r    CheckReport
		want bool
	}{
		{"clean", CheckReport{VertexCounts: []CountDiff{{Label: "user", Delta: 0}}, EdgeCounts: []CountDiff{{Label: "knows", Delta: 0}}}, true},
		{"vertex delta", CheckReport{VertexCounts: []CountDiff{{Label: "user", Delta: 1}}}, false},
		{"edge delta fully explained by dangling", CheckReport{EdgeCounts: []CountDiff{{Label: "knows", Delta: 3}}, DanglingTotal: 3}, true},
		{"edge delta partially explained by dangling", CheckReport{EdgeCounts: []CountDiff{{Label: "knows", Delta: 3}}, DanglingTotal: 1}, false},
		{"missing docs", CheckReport{Missing: []string{"u1"}}, false},
		{"mismatched docs", CheckReport{Mismatched: []string{"u1: field x differs"}}, false},
	}
	for _, tc := range cases {
		if got := tc.r.OK(); got != tc.want {
			t.Errorf("%s: OK() = %v, want %v", tc.name, got, tc.want)
		}
	}
}
