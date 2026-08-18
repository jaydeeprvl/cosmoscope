package migrate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCheckpointRoundTrip(t *testing.T) {
	dir := t.TempDir()
	c := &Checkpoint{
		Version: 1, SourceFP: "src", DestFP: "dst", KeySpec: "tenantId->pk",
		TransformHash: "abc123", PageSize: 500, Phase: "vertices",
		StartTS: 1000, VerticesCopied: 42, EdgesCopied: 7, EdgesDangling: 1,
		RUConsumed: 12.5, UpdatedAt: time.Unix(2000, 0).UTC(),
	}
	if err := c.Save(dir); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, err := LoadCheckpoint(dir)
	if err != nil {
		t.Fatalf("LoadCheckpoint: %v", err)
	}
	if got == nil {
		t.Fatal("LoadCheckpoint returned nil after Save")
	}
	if got.SourceFP != c.SourceFP || got.DestFP != c.DestFP || got.KeySpec != c.KeySpec ||
		got.TransformHash != c.TransformHash || got.PageSize != c.PageSize || got.Phase != c.Phase ||
		got.VerticesCopied != c.VerticesCopied || got.EdgesCopied != c.EdgesCopied ||
		got.EdgesDangling != c.EdgesDangling || got.RUConsumed != c.RUConsumed || got.StartTS != c.StartTS {
		t.Errorf("round trip mismatch: got %+v, want %+v", got, c)
	}
	if !got.UpdatedAt.Equal(c.UpdatedAt) {
		t.Errorf("UpdatedAt = %v, want %v", got.UpdatedAt, c.UpdatedAt)
	}
}

func TestLoadCheckpointAbsentIsNilNil(t *testing.T) {
	dir := t.TempDir()
	c, err := LoadCheckpoint(dir)
	if err != nil || c != nil {
		t.Errorf("LoadCheckpoint(empty dir) = %v, %v; want nil, nil", c, err)
	}
}

func TestCheckpointSaveIsAtomicNoTmpLeftover(t *testing.T) {
	dir := t.TempDir()
	c := &Checkpoint{Phase: "vertices"}
	if err := c.Save(dir); err != nil {
		t.Fatalf("Save: %v", err)
	}
	// Save again, to exercise the tmp-write-then-rename path a second time over an
	// existing checkpoint.
	c.Phase = "edges"
	if err := c.Save(dir); err != nil {
		t.Fatalf("second Save: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			t.Errorf("leftover tmp file %q after Save", e.Name())
		}
	}
	if _, err := os.Stat(filepath.Join(dir, checkpointFileName)); err != nil {
		t.Errorf("checkpoint.json missing after Save: %v", err)
	}
	got, err := LoadCheckpoint(dir)
	if err != nil || got == nil || got.Phase != "edges" {
		t.Errorf("LoadCheckpoint after second Save = %+v, %v; want Phase=edges", got, err)
	}
}

func TestKeyMapAppendReloadDedupeLastWins(t *testing.T) {
	dir := t.TempDir()
	km, err := OpenKeyMap(dir)
	if err != nil {
		t.Fatalf("OpenKeyMap: %v", err)
	}
	if err := km.Append([]KeyEntry{{ID: "v1", Key: "a"}, {ID: "v2", Key: "b"}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := km.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if v, ok := km.Get("v1"); !ok || v != "a" {
		t.Errorf("in-memory v1 = %q/%v, want a/true", v, ok)
	}

	// A later append for the same id, as if a resumed run re-derived it, must win —
	// both in memory and after a reload from disk.
	if err := km.Append([]KeyEntry{{ID: "v1", Key: "a-corrected"}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := km.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if v, ok := km.Get("v1"); !ok || v != "a-corrected" {
		t.Errorf("in-memory v1 after second append = %q/%v, want a-corrected/true", v, ok)
	}
	if err := km.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	km2, err := OpenKeyMap(dir)
	if err != nil {
		t.Fatalf("re-OpenKeyMap: %v", err)
	}
	defer km2.Close()
	if km2.Len() != 2 {
		t.Fatalf("Len = %d, want 2", km2.Len())
	}
	if v, ok := km2.Get("v1"); !ok || v != "a-corrected" {
		t.Errorf("v1 after reload = %q/%v, want a-corrected/true (last wins)", v, ok)
	}
	if v, ok := km2.Get("v2"); !ok || v != "b" {
		t.Errorf("v2 after reload = %q/%v, want b/true", v, ok)
	}
}

func TestKeyMapTruncatedLastLineTolerated(t *testing.T) {
	dir := t.TempDir()
	km, err := OpenKeyMap(dir)
	if err != nil {
		t.Fatalf("OpenKeyMap: %v", err)
	}
	if err := km.Append([]KeyEntry{{ID: "v1", Key: "a"}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := km.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := km.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate a crash mid-write: append a torn (non-JSON) trailing line directly.
	f, err := os.OpenFile(filepath.Join(dir, "keymap.ndjson"), os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open keymap for corruption: %v", err)
	}
	if _, err := f.WriteString(`{"id":"v2","k":"b`); err != nil {
		t.Fatalf("write torn line: %v", err)
	}
	f.Close()

	km2, err := OpenKeyMap(dir)
	if err != nil {
		t.Fatalf("re-OpenKeyMap over torn file: %v", err)
	}
	defer km2.Close()
	if v, ok := km2.Get("v1"); !ok || v != "a" {
		t.Errorf("v1 = %q/%v, want a/true (torn last line must not lose earlier entries)", v, ok)
	}
	if _, ok := km2.Get("v2"); ok {
		t.Error("v2 resolved from a torn line that should have been discarded")
	}
}

func TestDanglingLogAppend(t *testing.T) {
	dir := t.TempDir()
	dl, err := OpenDanglingLog(dir)
	if err != nil {
		t.Fatalf("OpenDanglingLog: %v", err)
	}
	if err := dl.Append(DanglingEntry{EdgeID: "e1", Reason: "missing-sink", Sink: "v9", SinkPartition: "old-9"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := dl.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := dl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	b, err := os.ReadFile(filepath.Join(dir, "dangling.ndjson"))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	got := string(b)
	for _, want := range []string{`"edgeId":"e1"`, `"reason":"missing-sink"`, `"sink":"v9"`, `"sinkPartition":"old-9"`} {
		if !strings.Contains(got, want) {
			t.Errorf("dangling.ndjson = %q, missing %q", got, want)
		}
	}
}

func TestCheckpointCompatible(t *testing.T) {
	base := &Checkpoint{SourceFP: "src", DestFP: "dst", KeySpec: "tenantId->pk", TransformHash: "h1", PageSize: 500}

	if err := base.Compatible(&Checkpoint{SourceFP: "src", DestFP: "dst", KeySpec: "tenantId->pk", TransformHash: "h1", PageSize: 500}); err != nil {
		t.Errorf("identical checkpoints reported incompatible: %v", err)
	}

	cases := []struct {
		name  string
		other *Checkpoint
		want  string
	}{
		{"source", &Checkpoint{SourceFP: "other", DestFP: "dst", KeySpec: "tenantId->pk", TransformHash: "h1", PageSize: 500}, "source"},
		{"dest", &Checkpoint{SourceFP: "src", DestFP: "other", KeySpec: "tenantId->pk", TransformHash: "h1", PageSize: 500}, "destination"},
		{"keySpec", &Checkpoint{SourceFP: "src", DestFP: "dst", KeySpec: "other", TransformHash: "h1", PageSize: 500}, "keySpec"},
		{"transform", &Checkpoint{SourceFP: "src", DestFP: "dst", KeySpec: "tenantId->pk", TransformHash: "other", PageSize: 500}, "transform"},
		{"pageSize", &Checkpoint{SourceFP: "src", DestFP: "dst", KeySpec: "tenantId->pk", TransformHash: "h1", PageSize: 100}, "pageSize"},
	}
	for _, tc := range cases {
		err := base.Compatible(tc.other)
		if err == nil {
			t.Errorf("%s: expected an incompatibility error", tc.name)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %q does not mention %q", tc.name, err.Error(), tc.want)
		}
		if !strings.Contains(err.Error(), "-restart") {
			t.Errorf("%s: error %q does not point the operator at -restart", tc.name, err.Error())
		}
	}
}

func TestTransformHashDeterministicAndSensitive(t *testing.T) {
	k, _ := ParseKeySpec("tenantId+scanId", "pk")
	opt := TransformOptions{Key: k, SourcePKProp: "itemid", DropOldKey: true, DropPropSuffixes: []string{"_lc"}}
	h1 := TransformHash(opt)
	h2 := TransformHash(opt)
	if h1 != h2 {
		t.Errorf("TransformHash not deterministic: %q vs %q", h1, h2)
	}

	changed := opt
	changed.DropOldKey = false
	if TransformHash(changed) == h1 {
		t.Error("TransformHash did not change when DropOldKey changed")
	}

	changed2 := opt
	changed2.DropPropSuffixes = []string{"_lc", "_norm"}
	if TransformHash(changed2) == h1 {
		t.Error("TransformHash did not change when DropPropSuffixes changed")
	}
}

func TestCountDanglingLogAbsentIsZero(t *testing.T) {
	dir := t.TempDir()
	n, err := CountDanglingLog(dir)
	if err != nil {
		t.Fatalf("CountDanglingLog: %v", err)
	}
	if n != 0 {
		t.Errorf("n = %d, want 0 for a dir with no dangling.ndjson", n)
	}
}

func TestCountDanglingLogCountsAppendedEntries(t *testing.T) {
	dir := t.TempDir()
	dl, err := OpenDanglingLog(dir)
	if err != nil {
		t.Fatalf("OpenDanglingLog: %v", err)
	}
	for _, id := range []string{"e1", "e2", "e3"} {
		if err := dl.Append(DanglingEntry{EdgeID: id, Reason: "missing-sink"}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := dl.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := dl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	n, err := CountDanglingLog(dir)
	if err != nil {
		t.Fatalf("CountDanglingLog: %v", err)
	}
	if n != 3 {
		t.Errorf("n = %d, want 3", n)
	}
}
