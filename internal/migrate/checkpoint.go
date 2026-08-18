package migrate

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const checkpointFileName = "checkpoint.json"

// Checkpoint is the durable state of one copy run, enough to detect whether a resume
// is safe and where to pick it up. It is written to <dir>/checkpoint.json.
type Checkpoint struct {
	Version int `json:"version"`

	// SourceFP, DestFP identify the source and destination containers (a caller-chosen
	// fingerprint, e.g. account/database/container). KeySpec and TransformHash pin the
	// re-keying rules. All four must match on resume, or the checkpoint is unusable
	// against the current invocation.
	SourceFP      string `json:"sourceFp"`
	DestFP        string `json:"destFp"`
	KeySpec       string `json:"keySpec"`
	TransformHash string `json:"transformHash"`
	PageSize      int32  `json:"pageSize"`

	// Phase is "vertices", "edges", or "done".
	Phase        string  `json:"phase"`
	Continuation *string `json:"continuation,omitempty"`

	StartTS int64 `json:"startTs"`

	VerticesCopied int64   `json:"verticesCopied"`
	EdgesCopied    int64   `json:"edgesCopied"`
	EdgesDangling  int64   `json:"edgesDangling"`
	RUConsumed     float64 `json:"ruConsumed"`

	UpdatedAt time.Time `json:"updatedAt"`
}

// LoadCheckpoint reads the checkpoint from dir. It returns (nil, nil), not an error,
// when no checkpoint exists yet — that is the normal state for a fresh run.
func LoadCheckpoint(dir string) (*Checkpoint, error) {
	b, err := os.ReadFile(filepath.Join(dir, checkpointFileName))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read checkpoint: %w", err)
	}
	var c Checkpoint
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("decode checkpoint: %w", err)
	}
	return &c, nil
}

// Save writes the checkpoint atomically: a temp file is written, fsynced, then
// renamed over the real path, so a crash mid-write never leaves a torn checkpoint.
func (c *Checkpoint) Save(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create checkpoint dir: %w", err)
	}
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return fmt.Errorf("encode checkpoint: %w", err)
	}
	path := filepath.Join(dir, checkpointFileName)
	tmp := path + ".tmp"

	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create checkpoint tmp: %w", err)
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("write checkpoint tmp: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("fsync checkpoint tmp: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("close checkpoint tmp: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename checkpoint into place: %w", err)
	}
	return nil
}

// Compatible reports whether other (typically the checkpoint freshly built from this
// invocation's flags) matches the on-disk one closely enough to resume from. The
// error names every field that changed, so the operator knows why -restart is needed.
func (c *Checkpoint) Compatible(other *Checkpoint) error {
	var mismatched []string
	if c.SourceFP != other.SourceFP {
		mismatched = append(mismatched, "source")
	}
	if c.DestFP != other.DestFP {
		mismatched = append(mismatched, "destination")
	}
	if c.KeySpec != other.KeySpec {
		mismatched = append(mismatched, "keySpec")
	}
	if c.TransformHash != other.TransformHash {
		mismatched = append(mismatched, "transform")
	}
	if c.PageSize != other.PageSize {
		mismatched = append(mismatched, "pageSize")
	}
	if len(mismatched) == 0 {
		return nil
	}
	return fmt.Errorf("checkpoint does not match this run's configuration (%s changed); use -restart to discard it and start over",
		strings.Join(mismatched, ", "))
}

// TransformHash fingerprints the parts of TransformOptions that change what gets
// written to a document, so a resumed run can refuse to continue with different
// re-keying rules than the ones that produced the checkpoint so far.
func TransformHash(opt TransformOptions) string {
	type canonical struct {
		Components   []string `json:"components"`
		TargetProp   string   `json:"targetProp"`
		SourcePKProp string   `json:"sourcePkProp"`
		DropOldKey   bool     `json:"dropOldKey"`
		DropSuffixes []string `json:"dropSuffixes"`
	}
	c := canonical{
		Components:   opt.Key.Components,
		TargetProp:   opt.Key.TargetProp,
		SourcePKProp: opt.SourcePKProp,
		DropOldKey:   opt.DropOldKey,
		DropSuffixes: opt.DropPropSuffixes,
	}
	b, _ := json.Marshal(c)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// KeyEntry is one id-to-new-key mapping, the unit keymap.ndjson is written in.
type KeyEntry struct {
	ID  string `json:"id"`
	Key string `json:"k"`
}

// KeyMap is the append-only, crash-safe record of every vertex id's derived new
// partition key. It is consulted constantly during the edges phase, so the whole
// thing is kept in memory; the file on disk exists purely so a resumed run does not
// have to re-derive keys it already computed.
type KeyMap struct {
	mu sync.Mutex
	m  map[string]string
	f  *os.File
	w  *bufio.Writer
}

// OpenKeyMap opens (creating if absent) <dir>/keymap.ndjson, replaying any existing
// lines into memory. Lines are applied in file order, so a later line for the same id
// wins — that is what makes replaying a partially-written page after a crash safe.
// A truncated final line (a crash mid-append) is tolerated and ignored.
func OpenKeyMap(dir string) (*KeyMap, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create checkpoint dir: %w", err)
	}
	path := filepath.Join(dir, "keymap.ndjson")

	m := make(map[string]string)
	if existing, err := os.ReadFile(path); err == nil {
		sc := bufio.NewScanner(bytes.NewReader(existing))
		sc.Buffer(make([]byte, 0, 64*1024), 16<<20)
		for sc.Scan() {
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 {
				continue
			}
			var e KeyEntry
			if err := json.Unmarshal(line, &e); err != nil {
				continue
			}
			m[e.ID] = e.Key
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read keymap: %w", err)
	}

	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open keymap: %w", err)
	}
	return &KeyMap{m: m, f: f, w: bufio.NewWriter(f)}, nil
}

// Append writes entries to the in-memory map and buffers them for the file; call
// Sync to make them durable. Later entries for the same id win, in memory and on
// disk, matching how OpenKeyMap replays the file.
func (km *KeyMap) Append(entries []KeyEntry) error {
	km.mu.Lock()
	defer km.mu.Unlock()
	for _, e := range entries {
		b, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("marshal keymap entry %q: %w", e.ID, err)
		}
		if _, err := km.w.Write(b); err != nil {
			return fmt.Errorf("write keymap entry: %w", err)
		}
		if err := km.w.WriteByte('\n'); err != nil {
			return fmt.Errorf("write keymap entry: %w", err)
		}
		km.m[e.ID] = e.Key
	}
	return nil
}

// Sync flushes buffered writes to the OS and fsyncs the file. Call it after Append
// whenever the caller is about to record progress (a checkpoint save) that assumes
// those entries are durable.
func (km *KeyMap) Sync() error {
	km.mu.Lock()
	defer km.mu.Unlock()
	if err := km.w.Flush(); err != nil {
		return fmt.Errorf("flush keymap: %w", err)
	}
	return km.f.Sync()
}

// Get looks up a vertex id's derived new partition key.
func (km *KeyMap) Get(id string) (string, bool) {
	km.mu.Lock()
	defer km.mu.Unlock()
	v, ok := km.m[id]
	return v, ok
}

// Len is the number of distinct ids currently mapped.
func (km *KeyMap) Len() int {
	km.mu.Lock()
	defer km.mu.Unlock()
	return len(km.m)
}

// Close flushes and closes the underlying file. It does not fsync; call Sync first
// if durability is required.
func (km *KeyMap) Close() error {
	km.mu.Lock()
	defer km.mu.Unlock()
	ferr := km.w.Flush()
	cerr := km.f.Close()
	if ferr != nil {
		return fmt.Errorf("flush keymap: %w", ferr)
	}
	if cerr != nil {
		return fmt.Errorf("close keymap: %w", cerr)
	}
	return nil
}

// DanglingEntry is one audit line: an edge whose endpoint could not be resolved (or
// re-derived) during migration, recorded rather than silently dropped.
type DanglingEntry struct {
	EdgeID        string `json:"edgeId"`
	Reason        string `json:"reason"`
	Sink          string `json:"sink,omitempty"`
	SinkPartition string `json:"sinkPartition,omitempty"`
}

// DanglingLog is the append-only audit trail at <dir>/dangling.ndjson.
type DanglingLog struct {
	mu sync.Mutex
	f  *os.File
	w  *bufio.Writer
}

// OpenDanglingLog opens (creating if absent) <dir>/dangling.ndjson for appending.
func OpenDanglingLog(dir string) (*DanglingLog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create checkpoint dir: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "dangling.ndjson"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open dangling log: %w", err)
	}
	return &DanglingLog{f: f, w: bufio.NewWriter(f)}, nil
}

// Append records one dangling-edge audit line.
func (d *DanglingLog) Append(e DanglingEntry) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	b, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal dangling entry %q: %w", e.EdgeID, err)
	}
	if _, err := d.w.Write(b); err != nil {
		return fmt.Errorf("write dangling entry: %w", err)
	}
	return d.w.WriteByte('\n')
}

// Sync flushes buffered writes to the OS and fsyncs the file.
func (d *DanglingLog) Sync() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.w.Flush(); err != nil {
		return fmt.Errorf("flush dangling log: %w", err)
	}
	return d.f.Sync()
}

// CountDanglingLog counts the entries recorded in <dir>/dangling.ndjson, for a
// caller (migrate check) that wants to explain an edge-count mismatch between source
// and destination as expected fallout from skipped dangling edges rather than data
// loss. It returns 0, nil when the file does not exist — a checkpoint dir from a run
// with no dangling edges never creates one.
func CountDanglingLog(dir string) (int64, error) {
	b, err := os.ReadFile(filepath.Join(dir, "dangling.ndjson"))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("read dangling log: %w", err)
	}
	var n int64
	sc := bufio.NewScanner(bytes.NewReader(b))
	sc.Buffer(make([]byte, 0, 64*1024), 16<<20)
	for sc.Scan() {
		if len(bytes.TrimSpace(sc.Bytes())) > 0 {
			n++
		}
	}
	return n, nil
}

// Close flushes and closes the underlying file.
func (d *DanglingLog) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	ferr := d.w.Flush()
	cerr := d.f.Close()
	if ferr != nil {
		return fmt.Errorf("flush dangling log: %w", ferr)
	}
	if cerr != nil {
		return fmt.Errorf("close dangling log: %w", cerr)
	}
	return nil
}
