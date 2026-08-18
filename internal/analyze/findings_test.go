package analyze

import (
	"encoding/json"
	"testing"
)

// Severity must round-trip through the JSON it renders, case-insensitively, since this
// is what lets a bundle written by report.JSON be decoded back by the offline verify
// command.
func TestSeverityJSONRoundTrip(t *testing.T) {
	for _, sev := range []Severity{Info, Low, Medium, High, Critical} {
		b, err := sev.MarshalJSON()
		if err != nil {
			t.Fatalf("MarshalJSON(%v): %v", sev, err)
		}
		var got Severity
		if err := got.UnmarshalJSON(b); err != nil {
			t.Fatalf("UnmarshalJSON(%s): %v", b, err)
		}
		if got != sev {
			t.Errorf("round-trip %v -> %s -> %v, want %v", sev, b, got, sev)
		}
	}
}

func TestSeverityUnmarshalJSON(t *testing.T) {
	cases := map[string]Severity{
		`"CRITICAL"`: Critical,
		`"critical"`: Critical,
		`"High"`:     High,
		`"medium"`:   Medium,
		`"low"`:      Low,
		`"info"`:     Info,
		`0`:          Info,
		`3`:          High,
	}
	for in, want := range cases {
		var got Severity
		if err := got.UnmarshalJSON([]byte(in)); err != nil {
			t.Errorf("UnmarshalJSON(%s): %v", in, err)
			continue
		}
		if got != want {
			t.Errorf("UnmarshalJSON(%s) = %v, want %v", in, got, want)
		}
	}

	var bad Severity
	if err := bad.UnmarshalJSON([]byte(`"NOT-A-SEVERITY"`)); err == nil {
		t.Error("UnmarshalJSON accepted an unknown label without error")
	}
}

// A Finding is what actually gets encoded and decoded in practice; make sure Severity's
// custom (Un)MarshalJSON is wired through the struct, not just callable directly.
func TestFindingSeverityRoundTripsThroughStruct(t *testing.T) {
	f := Finding{ID: "f1", Severity: High, Title: "t"}
	b, err := json.Marshal(f)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var back Finding
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if back.Severity != High {
		t.Errorf("Severity round-tripped as %v, want %v", back.Severity, High)
	}
}
