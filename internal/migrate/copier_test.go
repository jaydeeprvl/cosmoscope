package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
)

// --- fixtures ---------------------------------------------------------------------

func mkVertex(t *testing.T, id, tenant, oldPK string) *graphmodel.Doc {
	t.Helper()
	raw := fmt.Sprintf(`{"id":%q,"label":"user","itemid":%q,"tenantId":[{"id":"p1","_value":%q}]}`,
		id, oldPK, tenant)
	var d graphmodel.Doc
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("unmarshal vertex fixture: %v", err)
	}
	return &d
}

// mkVertexNoTenant builds a vertex missing the key component, for underivable-vertex
// scenarios.
func mkVertexNoTenant(t *testing.T, id, oldPK string) *graphmodel.Doc {
	t.Helper()
	raw := fmt.Sprintf(`{"id":%q,"label":"user","itemid":%q}`, id, oldPK)
	var d graphmodel.Doc
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("unmarshal vertex fixture: %v", err)
	}
	return &d
}

func mkEdge(t *testing.T, id, src, srcOldPK, sink, sinkOldPK string) *graphmodel.Doc {
	t.Helper()
	raw := fmt.Sprintf(`{"id":%q,"label":"knows","_isEdge":true,"_vertexId":%q,"_vertexLabel":"user",
		"itemid":%q,"_sink":%q,"_sinkLabel":"user","_sinkPartition":%q}`,
		id, src, srcOldPK, sink, sinkOldPK)
	var d graphmodel.Doc
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("unmarshal edge fixture: %v", err)
	}
	return &d
}

func testTransformOpt() TransformOptions {
	k, _ := ParseKeySpec("tenantId", "pk")
	return TransformOptions{Key: k, SourcePKProp: "itemid"}
}

// --- fakes --------------------------------------------------------------------------

type fakePage struct {
	docs []*graphmodel.Doc
	ru   float64
}

// fakeSource implements Source entirely in memory. vertexPages/edgePages are served
// in order as QueryPage is called, using the continuation token as a page index.
// queryErrAt lets a test fail one specific call (by 0-based call count) to a given
// sql, simulating a transient error mid-scan.
type fakeSource struct {
	mu sync.Mutex

	vertexPages []fakePage
	edgePages   []fakePage

	queryErrAt map[string]int
	queryCalls map[string]int

	// readDocs is keyed "id|pk" so a test can assert the copier looked the document
	// up under the correct old partition key.
	readDocs map[string]*graphmodel.Doc
	readRU   float64
	// readErrSeq lets a test inject a sequence of errors (e.g. throttles) before a
	// ReadDoc(id, ...) call succeeds, regardless of pk.
	readErrSeq map[string][]error
	readCalls  map[string]int
}

func (f *fakeSource) QueryPage(_ context.Context, sql string, cont *string, _ int32) (Page, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	idx := 0
	if cont != nil {
		n, err := strconv.Atoi(*cont)
		if err != nil {
			return Page{}, fmt.Errorf("bad continuation %q", *cont)
		}
		idx = n
	}

	if f.queryCalls == nil {
		f.queryCalls = map[string]int{}
	}
	callN := f.queryCalls[sql]
	f.queryCalls[sql]++
	if at, ok := f.queryErrAt[sql]; ok && at == callN {
		return Page{}, errors.New("injected transient query error")
	}

	pages := f.vertexPages
	if sql == edgeSQL {
		pages = f.edgePages
	}
	if idx >= len(pages) {
		return Page{}, nil
	}
	p := pages[idx]
	var next *string
	if idx+1 < len(pages) {
		s := strconv.Itoa(idx + 1)
		next = &s
	}
	return Page{Docs: p.docs, Continuation: next, ChargeRU: p.ru}, nil
}

func (f *fakeSource) ReadDoc(_ context.Context, id, pk string) (*graphmodel.Doc, float64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.readCalls == nil {
		f.readCalls = map[string]int{}
	}
	n := f.readCalls[id]
	f.readCalls[id]++

	if errs, ok := f.readErrSeq[id]; ok && n < len(errs) {
		return nil, 0, errs[n]
	}
	d, ok := f.readDocs[id+"|"+pk]
	if !ok {
		return nil, 0, ErrNotFound
	}
	return d, f.readRU, nil
}

// fakeDest implements Dest in memory, keyed by pk+"|"+doc id so concurrent workers
// touching different documents never collide. throttleFirstN lets a test make a
// specific key throttle N times before succeeding.
type fakeDest struct {
	mu             sync.Mutex
	items          map[string][]byte
	ru             float64
	throttleFirstN map[string]int
	callCount      map[string]int
	hardErr        map[string]error
}

func (f *fakeDest) key(pk string, doc []byte) string {
	var m map[string]json.RawMessage
	json.Unmarshal(doc, &m)
	var id string
	json.Unmarshal(m["id"], &id)
	return pk + "|" + id
}

func (f *fakeDest) Upsert(_ context.Context, pk string, doc []byte) (float64, error) {
	key := f.key(pk, doc)

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.callCount == nil {
		f.callCount = map[string]int{}
	}
	n := f.callCount[key]
	f.callCount[key]++

	if err, ok := f.hardErr[key]; ok {
		return 0, err
	}
	if want := f.throttleFirstN[key]; n < want {
		return 0, &ThrottledError{RetryAfter: time.Millisecond}
	}
	if f.items == nil {
		f.items = map[string][]byte{}
	}
	f.items[key] = doc
	return f.ru, nil
}

func baseOpt(dir string) CopyOptions {
	return CopyOptions{
		Transform:     testTransformOpt(),
		CheckpointDir: dir,
		Workers:       4,
		PageSize:      500,
		SourceFP:      "src", DestFP: "dst",
		Now: time.Now,
	}
}

// --- tests --------------------------------------------------------------------------

func TestCopierHappyPathTwoPhases(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{
		vertexPages: []fakePage{{docs: []*graphmodel.Doc{
			mkVertex(t, "u1", "acme", "old-u1"),
			mkVertex(t, "u2", "acme", "old-u2"),
			mkVertex(t, "u3", "globex", "old-u3"),
		}, ru: 5}},
		edgePages: []fakePage{{docs: []*graphmodel.Doc{
			mkEdge(t, "e1", "u1", "old-u1", "u2", "old-u2"), // local: both acme
			mkEdge(t, "e2", "u2", "old-u2", "u3", "old-u3"), // cross-partition
		}, ru: 3}},
	}
	dst := &fakeDest{}

	c := NewCopier(src, dst, baseOpt(dir))
	sum, err := c.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Vertices != 3 || sum.Edges != 2 || sum.Dangling != 0 {
		t.Errorf("Summary = %+v, want Vertices=3 Edges=2 Dangling=0", sum)
	}
	if sum.Phase != "done" {
		t.Errorf("Phase = %q, want done", sum.Phase)
	}
	if len(dst.items) != 5 {
		t.Fatalf("dest has %d items, want 5", len(dst.items))
	}
	if _, ok := dst.items["acme|u1"]; !ok {
		t.Error("vertex u1 not upserted under its new key")
	}
	edgeDoc, ok := dst.items["acme|e2"]
	if !ok {
		t.Fatal("cross-partition edge e2 not upserted under its source's new key")
	}
	var m map[string]json.RawMessage
	json.Unmarshal(edgeDoc, &m)
	if got := flatString(t, m["_sinkPartition"]); got != "globex" {
		t.Errorf("e2 _sinkPartition = %q, want globex", got)
	}

	cp, err := LoadCheckpoint(dir)
	if err != nil || cp == nil || cp.Phase != "done" {
		t.Errorf("checkpoint after completion = %+v, %v; want Phase=done", cp, err)
	}
}

func TestCopierCrashResumeNoLostDocs(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{
		vertexPages: []fakePage{
			{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1"), mkVertex(t, "u2", "acme", "o2")}},
			{docs: []*graphmodel.Doc{mkVertex(t, "u3", "acme", "o3"), mkVertex(t, "u4", "acme", "o4")}},
		},
		edgePages: []fakePage{
			{docs: []*graphmodel.Doc{mkEdge(t, "e1", "u1", "o1", "u2", "o2"), mkEdge(t, "e2", "u2", "o2", "u3", "o3")}},
			{docs: []*graphmodel.Doc{mkEdge(t, "e3", "u3", "o3", "u4", "o4"), mkEdge(t, "e4", "u4", "o4", "u1", "o1")}},
		},
		queryErrAt: map[string]int{edgeSQL: 1}, // fail the *second* edges page query
	}
	dst := &fakeDest{}

	c1 := NewCopier(src, dst, baseOpt(dir))
	sum1, err := c1.Run(context.Background())
	if err == nil {
		t.Fatal("expected the first run to fail on the injected error")
	}
	if sum1.Phase != "edges" {
		t.Errorf("Phase after crash = %q, want edges", sum1.Phase)
	}
	if len(dst.items) != 6 { // 4 vertices + 2 edges from the first edge page
		t.Fatalf("dest has %d items after crash, want 6", len(dst.items))
	}

	// A fresh Copier against the same checkpoint dir, source and dest — as if the
	// process restarted.
	c2 := NewCopier(src, dst, baseOpt(dir))
	sum2, err := c2.Run(context.Background())
	if err != nil {
		t.Fatalf("resumed Run: %v", err)
	}
	if sum2.Phase != "done" {
		t.Errorf("Phase after resume = %q, want done", sum2.Phase)
	}
	if sum2.Vertices != 0 {
		t.Errorf("resumed run re-processed %d vertices, want 0 (vertices phase was already done)", sum2.Vertices)
	}
	if sum2.Edges != 2 {
		t.Errorf("resumed run processed %d edges, want 2 (the remaining page)", sum2.Edges)
	}
	if len(dst.items) != 8 { // 4 vertices + 4 edges, nothing lost or duplicated
		t.Fatalf("dest has %d items after resume, want 8", len(dst.items))
	}
	if src.queryCalls[vertexSQL] != 2 {
		t.Errorf("vertices phase queried %d times across both runs, want 2 (never re-run)", src.queryCalls[vertexSQL])
	}
}

func TestCopierResumeDirectlyIntoEdges(t *testing.T) {
	dir := t.TempDir()
	opt := baseOpt(dir)

	// Hand-build a checkpoint and keymap as if the vertices phase already finished in
	// a prior process.
	cp := &Checkpoint{
		Version: 1, SourceFP: opt.SourceFP, DestFP: opt.DestFP,
		KeySpec: opt.Transform.Key.String(), TransformHash: TransformHash(opt.Transform),
		PageSize: opt.PageSize, Phase: "edges", VerticesCopied: 2,
	}
	if err := cp.Save(dir); err != nil {
		t.Fatalf("Save checkpoint: %v", err)
	}
	km, err := OpenKeyMap(dir)
	if err != nil {
		t.Fatalf("OpenKeyMap: %v", err)
	}
	if err := km.Append([]KeyEntry{{ID: "u1", Key: "acme"}, {ID: "u2", Key: "acme"}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := km.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := km.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	src := &fakeSource{
		vertexPages: []fakePage{{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1")}}}, // must not be queried
		edgePages:   []fakePage{{docs: []*graphmodel.Doc{mkEdge(t, "e1", "u1", "o1", "u2", "o2")}}},
	}
	dst := &fakeDest{}

	c := NewCopier(src, dst, opt)
	sum, err := c.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if src.queryCalls[vertexSQL] != 0 {
		t.Errorf("vertices phase was queried %d times, want 0 (resumed straight into edges)", src.queryCalls[vertexSQL])
	}
	if sum.Vertices != 0 || sum.Edges != 1 {
		t.Errorf("Summary = %+v, want Vertices=0 Edges=1", sum)
	}
}

func TestCopierSinkMissFallbackReadDocCachesResult(t *testing.T) {
	dir := t.TempDir()
	// Only u1 is seen during the vertices phase; u2 (the sink of both edges) is not,
	// forcing a keymap miss and a ReadDoc fallback on the first edge.
	sink := mkVertex(t, "u2", "acme", "o2")
	src := &fakeSource{
		vertexPages: []fakePage{{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1")}}},
		edgePages: []fakePage{{docs: []*graphmodel.Doc{
			mkEdge(t, "e1", "u1", "o1", "u2", "o2"),
			mkEdge(t, "e2", "u1", "o1", "u2", "o2"),
		}}},
		readDocs: map[string]*graphmodel.Doc{"u2|o2": sink},
	}
	dst := &fakeDest{}

	c := NewCopier(src, dst, baseOpt(dir))
	sum, err := c.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Edges != 2 || sum.Dangling != 0 {
		t.Errorf("Summary = %+v, want Edges=2 Dangling=0", sum)
	}
	if src.readCalls["u2"] != 1 {
		t.Errorf("ReadDoc(u2) called %d times, want 1 (second edge should hit the cached key)", src.readCalls["u2"])
	}
	if _, ok := dst.items["acme|e2"]; !ok {
		t.Error("second edge to the fallback-resolved sink was not upserted")
	}
}

func TestCopierMissingSinkSkipsByDefault(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{
		vertexPages: []fakePage{{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1")}}},
		edgePages:   []fakePage{{docs: []*graphmodel.Doc{mkEdge(t, "e1", "u1", "o1", "ghost", "o-ghost")}}},
		// no readDocs entry for ghost: ReadDoc returns ErrNotFound
	}
	dst := &fakeDest{}

	c := NewCopier(src, dst, baseOpt(dir))
	sum, err := c.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Edges != 0 || sum.Dangling != 1 {
		t.Errorf("Summary = %+v, want Edges=0 Dangling=1", sum)
	}
	b, err := os.ReadFile(filepath.Join(dir, "dangling.ndjson"))
	if err != nil {
		t.Fatalf("read dangling.ndjson: %v", err)
	}
	if !strings.Contains(string(b), `"reason":"missing-sink"`) || !strings.Contains(string(b), `"edgeId":"e1"`) {
		t.Errorf("dangling.ndjson = %q, missing expected fields", b)
	}
}

func TestCopierMissingSinkFailsWhenConfigured(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{
		vertexPages: []fakePage{{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1")}}},
		edgePages:   []fakePage{{docs: []*graphmodel.Doc{mkEdge(t, "e1", "u1", "o1", "ghost", "o-ghost")}}},
	}
	dst := &fakeDest{}
	opt := baseOpt(dir)
	opt.Dangling = DanglingFail

	c := NewCopier(src, dst, opt)
	_, err := c.Run(context.Background())
	if err == nil {
		t.Fatal("expected an error with DanglingFail on a missing sink")
	}
	if !strings.Contains(err.Error(), "e1") || !strings.Contains(err.Error(), "ghost") {
		t.Errorf("error %q does not name the edge and its missing sink", err)
	}
}

func TestCopierUnderivableVertexSkipsByDefault(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{
		vertexPages: []fakePage{{docs: []*graphmodel.Doc{
			mkVertex(t, "u1", "acme", "o1"),
			mkVertexNoTenant(t, "u2", "o2"), // missing the key component
		}}},
	}
	dst := &fakeDest{}

	c := NewCopier(src, dst, baseOpt(dir))
	sum, err := c.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Vertices != 1 || sum.Dangling != 1 {
		t.Errorf("Summary = %+v, want Vertices=1 Dangling=1", sum)
	}
	if _, ok := dst.items["acme|u1"]; !ok {
		t.Error("the derivable vertex was not upserted")
	}
	b, err := os.ReadFile(filepath.Join(dir, "dangling.ndjson"))
	if err != nil {
		t.Fatalf("read dangling.ndjson: %v", err)
	}
	if !strings.Contains(string(b), `"reason":"underivable-vertex"`) || !strings.Contains(string(b), `"edgeId":"u2"`) {
		t.Errorf("dangling.ndjson = %q, missing expected fields", b)
	}
}

func TestCopierUnderivableVertexFailsWhenConfigured(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{
		vertexPages: []fakePage{{docs: []*graphmodel.Doc{mkVertexNoTenant(t, "u2", "o2")}}},
	}
	dst := &fakeDest{}
	opt := baseOpt(dir)
	opt.Dangling = DanglingFail

	c := NewCopier(src, dst, opt)
	_, err := c.Run(context.Background())
	if err == nil {
		t.Fatal("expected an error with DanglingFail on an underivable vertex")
	}
	if !strings.Contains(err.Error(), "u2") {
		t.Errorf("error %q does not name the vertex", err)
	}
}

func TestCopierRetries429AndSucceeds(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{vertexPages: []fakePage{{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1")}}}}
	dst := &fakeDest{throttleFirstN: map[string]int{"acme|u1": 2}}

	c := NewCopier(src, dst, baseOpt(dir))
	sum, err := c.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Vertices != 1 {
		t.Errorf("Vertices = %d, want 1", sum.Vertices)
	}
	if sum.Retried429 != 2 {
		t.Errorf("Retried429 = %d, want 2", sum.Retried429)
	}
	if _, ok := dst.items["acme|u1"]; !ok {
		t.Error("vertex never committed despite eventually succeeding")
	}
}

// fakeClock lets the rate limiter's math be tested without a real wall-clock sleep:
// each call jumps forward a large, fixed amount, so a handful of internal polling
// iterations refill the bucket instead of dozens across real elapsed milliseconds.
type fakeClock struct {
	mu    sync.Mutex
	t     time.Time
	calls int
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	c.t = c.t.Add(500 * time.Millisecond)
	return c.t
}

func (c *fakeClock) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func TestCopierRateLimiterPacesWorkers(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{vertexPages: []fakePage{{docs: []*graphmodel.Doc{
		mkVertex(t, "u1", "acme", "o1"),
		mkVertex(t, "u2", "acme", "o2"),
		mkVertex(t, "u3", "acme", "o3"),
	}}}}
	dst := &fakeDest{ru: 100} // each upsert costs far more than the budget refills per tick

	clock := &fakeClock{t: time.Unix(0, 0)}
	opt := baseOpt(dir)
	opt.Workers = 1 // serialize, so the budget is provably shared and exhausted in order
	opt.MaxRUPerSec = 10
	opt.Now = clock.now

	c := NewCopier(src, dst, opt)
	sum, err := c.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Vertices != 3 {
		t.Fatalf("Vertices = %d, want 3", sum.Vertices)
	}
	// Three 100-RU upserts against a 10-RU/s budget cannot complete without the
	// limiter polling the clock repeatedly to observe the budget refilling.
	if got := clock.count(); got < 6 {
		t.Errorf("clock was read %d times, want at least 6 (limiter should have paced the workers)", got)
	}
}

func TestCopierDryRunPerformsNoWrites(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{
		vertexPages: []fakePage{{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1"), mkVertex(t, "u2", "acme", "o2")}}},
		edgePages:   []fakePage{{docs: []*graphmodel.Doc{mkEdge(t, "e1", "u1", "o1", "u2", "o2")}}},
	}
	dst := &fakeDest{}
	opt := baseOpt(dir)
	opt.DryRun = true

	c := NewCopier(src, dst, opt)
	sum, err := c.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(dst.items) != 0 {
		t.Errorf("dry run performed %d writes, want 0", len(dst.items))
	}
	if sum.Vertices != 2 || sum.Edges != 1 {
		t.Errorf("Summary = %+v, want Vertices=2 Edges=1 (projected)", sum)
	}
	if !sum.DryRun {
		t.Error("Summary.DryRun = false, want true")
	}
	if _, err := os.Stat(dir); err == nil {
		if entries, _ := os.ReadDir(dir); len(entries) != 0 {
			t.Errorf("dry run created files in the checkpoint dir: %v", entries)
		}
	}
}

func TestCopierDryRunLimitBoundsPagesPerPhase(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{
		vertexPages: []fakePage{
			{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1")}},
			{docs: []*graphmodel.Doc{mkVertex(t, "u2", "acme", "o2")}},
		},
	}
	dst := &fakeDest{}
	opt := baseOpt(dir)
	opt.DryRun = true
	opt.DryRunLimit = 1

	c := NewCopier(src, dst, opt)
	sum, err := c.Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if sum.Vertices != 1 {
		t.Errorf("Vertices = %d, want 1 (DryRunLimit=1 page)", sum.Vertices)
	}
	if sum.Phase != "vertices" {
		t.Errorf("Phase = %q, want vertices (stopped early by the limit)", sum.Phase)
	}
}

func TestCopierContextCancellationStopsCleanly(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{
		vertexPages: []fakePage{
			{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1")}},
			{docs: []*graphmodel.Doc{mkVertex(t, "u2", "acme", "o2")}},
		},
	}
	dst := &fakeDest{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled before Run starts

	c := NewCopier(src, dst, baseOpt(dir))
	sum, err := c.Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if sum.Phase != "vertices" {
		t.Errorf("Phase = %q, want vertices", sum.Phase)
	}
}

func TestCheckpointCompatibleRejectsResumeAcrossDifferentTransform(t *testing.T) {
	dir := t.TempDir()
	src := &fakeSource{vertexPages: []fakePage{{docs: []*graphmodel.Doc{mkVertex(t, "u1", "acme", "o1")}}}}
	dst := &fakeDest{}
	opt := baseOpt(dir)

	c1 := NewCopier(src, dst, opt)
	if _, err := c1.Run(context.Background()); err != nil {
		t.Fatalf("first Run: %v", err)
	}

	// Same checkpoint dir, but a different key spec — must not silently resume.
	opt2 := baseOpt(dir)
	opt2.Transform.Key, _ = ParseKeySpec("tenantId", "differentTarget")
	c2 := NewCopier(src, dst, opt2)
	if _, err := c2.Run(context.Background()); err == nil {
		t.Fatal("expected an error resuming with a different key spec")
	} else if !strings.Contains(err.Error(), "restart") {
		t.Errorf("error %q does not mention -restart", err)
	}
}
