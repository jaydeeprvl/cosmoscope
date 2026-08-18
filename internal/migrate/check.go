package migrate

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"text/tabwriter"
)

// LabelCount is one label's document count, the shape a
// "SELECT c.label AS label, COUNT(1) AS n FROM c ... GROUP BY c.label" query returns.
type LabelCount struct {
	Label string `json:"label"`
	N     int64  `json:"n"`
}

// CountDiff compares one label's count between the source and destination containers.
// Delta is Source - Dest; zero means the label copied cleanly.
type CountDiff struct {
	Label  string `json:"label"`
	Source int64  `json:"source"`
	Dest   int64  `json:"dest"`
	Delta  int64  `json:"delta"`
}

// DiffLabelCounts compares per-label counts from the source and destination
// containers, producing one row per label seen on either side, sorted by label. A
// label present on only one side is reported with a zero count on the other.
//
// A nonzero Delta is not, by itself, proof of data loss: an (id, newPartitionKey)
// collision after re-keying is silently absorbed by Upsert (the later document simply
// overwrites the earlier one under the same key), which reduces the destination's
// count without the copier ever seeing an error. A count mismatch should be
// cross-checked against the dangling log and the sampled equivalence check before
// being treated as a migration bug.
func DiffLabelCounts(source, dest []LabelCount) []CountDiff {
	src := map[string]int64{}
	for _, c := range source {
		src[c.Label] += c.N
	}
	dst := map[string]int64{}
	for _, c := range dest {
		dst[c.Label] += c.N
	}

	labels := map[string]bool{}
	for l := range src {
		labels[l] = true
	}
	for l := range dst {
		labels[l] = true
	}

	out := make([]CountDiff, 0, len(labels))
	for l := range labels {
		out = append(out, CountDiff{Label: l, Source: src[l], Dest: dst[l], Delta: src[l] - dst[l]})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Label < out[j].Label })
	return out
}

// TotalDelta sums Delta across rows.
func TotalDelta(diffs []CountDiff) int64 {
	var t int64
	for _, d := range diffs {
		t += d.Delta
	}
	return t
}

// CompareAgainstDest reports whether wantDoc (the bytes TransformVertex or
// TransformEdge produced for a sampled source document) matches gotRaw (what a point
// read of the destination returned under that document's expected (id, newKey)),
// after stripping the server properties Cosmos assigns to every write in the
// destination container. detail describes the first difference found; it is empty
// when the documents match.
func CompareAgainstDest(wantDoc, gotRaw []byte) (equal bool, detail string, err error) {
	var want, got map[string]json.RawMessage
	if err := json.Unmarshal(wantDoc, &want); err != nil {
		return false, "", fmt.Errorf("decode expected document: %w", err)
	}
	if err := json.Unmarshal(gotRaw, &got); err != nil {
		return false, "", fmt.Errorf("decode destination document: %w", err)
	}
	for k := range got {
		if serverProps[k] {
			delete(got, k)
		}
	}

	keys := make(map[string]bool, len(want)+len(got))
	for k := range want {
		keys[k] = true
	}
	for k := range got {
		keys[k] = true
	}
	sortedKeys := make([]string, 0, len(keys))
	for k := range keys {
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	for _, k := range sortedKeys {
		wv, wok := want[k]
		gv, gok := got[k]
		switch {
		case wok && !gok:
			return false, fmt.Sprintf("field %q missing in destination", k), nil
		case !wok && gok:
			return false, fmt.Sprintf("field %q present in destination but not expected", k), nil
		case !jsonEqual(wv, gv):
			return false, fmt.Sprintf("field %q differs: want %s, got %s", k, wv, gv), nil
		}
	}
	return true, "", nil
}

// jsonEqual compares two JSON values for semantic equality, ignoring whitespace and
// object key order — a byte-for-byte comparison of raw JSON would spuriously flag
// documents whose fields serialize in a different order.
func jsonEqual(a, b json.RawMessage) bool {
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		return string(a) == string(b)
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		return string(a) == string(b)
	}
	na, err := json.Marshal(va)
	if err != nil {
		return string(a) == string(b)
	}
	nb, err := json.Marshal(vb)
	if err != nil {
		return string(a) == string(b)
	}
	return string(na) == string(nb)
}

// CheckReport is the outcome of `migrate check`: how source and destination document
// counts compare, and the result of deep-comparing a sample of documents.
type CheckReport struct {
	VertexCounts  []CountDiff `json:"vertexCounts"`
	EdgeCounts    []CountDiff `json:"edgeCounts"`
	DanglingTotal int64       `json:"danglingTotal"`

	Sampled    int      `json:"sampled"`
	Missing    []string `json:"missing,omitempty"`
	Mismatched []string `json:"mismatched,omitempty"`
}

// OK reports whether the check found no discrepancies: every label's count matches
// (vertex counts exactly, edge counts once the dangling total is accounted for), and
// every sampled document was found and matched byte-for-byte (modulo server props).
func (r *CheckReport) OK() bool {
	for _, d := range r.VertexCounts {
		if d.Delta != 0 {
			return false
		}
	}
	if TotalDelta(r.EdgeCounts)-r.DanglingTotal != 0 {
		return false
	}
	return len(r.Missing) == 0 && len(r.Mismatched) == 0
}

// Text writes a human-readable report.
func (r *CheckReport) Text(w io.Writer) {
	t := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintf(t, "Copy-integrity check\n")
	fmt.Fprintf(t, "Sampled\t%d documents\n", r.Sampled)
	fmt.Fprintf(t, "Missing in destination\t%d\n", len(r.Missing))
	fmt.Fprintf(t, "Mismatched\t%d\n", len(r.Mismatched))
	fmt.Fprintf(t, "Dangling edges (from checkpoint)\t%d\n", r.DanglingTotal)
	t.Flush()

	printDiffs := func(title string, diffs []CountDiff) {
		fmt.Fprintf(w, "\n%s\n", title)
		t := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
		fmt.Fprintf(t, "  LABEL\tSOURCE\tDEST\tDELTA\n")
		for _, d := range diffs {
			mark := ""
			if d.Delta != 0 {
				mark = "  <-"
			}
			fmt.Fprintf(t, "  %s\t%d\t%d\t%d%s\n", d.Label, d.Source, d.Dest, d.Delta, mark)
		}
		t.Flush()
	}
	printDiffs("Vertex counts by label", r.VertexCounts)
	printDiffs("Edge counts by label", r.EdgeCounts)
	if adj := TotalDelta(r.EdgeCounts) - r.DanglingTotal; adj != 0 {
		fmt.Fprintf(w, "\nEdge delta after subtracting dangling edges: %d (want 0)\n", adj)
	}

	if len(r.Missing) > 0 {
		fmt.Fprintf(w, "\nMissing in destination:\n")
		for _, id := range r.Missing {
			fmt.Fprintf(w, "  %s\n", id)
		}
	}
	if len(r.Mismatched) > 0 {
		fmt.Fprintf(w, "\nMismatched:\n")
		for _, m := range r.Mismatched {
			fmt.Fprintf(w, "  %s\n", m)
		}
	}
	if r.OK() {
		fmt.Fprintf(w, "\nOK — no discrepancies found.\n")
	} else {
		fmt.Fprintf(w, "\nFAIL — discrepancies found. A count mismatch alone can also mean an "+
			"(id, newPartitionKey) collision was silently absorbed by upsert; check the sampled "+
			"results above before assuming data loss.\n")
	}
}

// JSON writes the report as JSON.
func (r *CheckReport) JSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(r)
}
