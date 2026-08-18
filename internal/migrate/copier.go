package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
)

// ErrNotFound is returned by Source.ReadDoc when the requested document does not
// exist (or is not visible under the given partition key).
var ErrNotFound = errors.New("document not found")

// errUnderivable wraps a KeySpec.Derive failure encountered while resolving an edge
// endpoint during the edges phase, so the copier can route it through the same
// dangling-edge policy as a missing document without confusing the two reasons in the
// audit log.
var errUnderivable = errors.New("vertex could not be re-keyed")

// ThrottledError signals that a request was throttled (Cosmos 429). RetryAfter is the
// wait Cosmos asked for, when it supplied one. This package never imports
// azcosmos/azcore — it stays pure so it can be tested without a network — so a Source
// or Dest adapter for a real account is what translates a transport-level 429 into
// this type.
type ThrottledError struct {
	RetryAfter time.Duration
}

func (e *ThrottledError) Error() string {
	return fmt.Sprintf("throttled (429): retry after %s", e.RetryAfter)
}

// IsThrottled reports whether err is, or wraps, a ThrottledError.
func IsThrottled(err error) bool {
	var te *ThrottledError
	return errors.As(err, &te)
}

// Page is one page of a source query.
type Page struct {
	Docs         []*graphmodel.Doc
	Continuation *string
	ChargeRU     float64
}

// Source is what the copier reads from. QueryPage pages a SQL query; cont is nil for
// the first page and echoed back from the previous Page.Continuation thereafter — a
// nil returned Continuation means the query is exhausted. ReadDoc is a point read,
// used only as a fallback when an edge's endpoint was not seen during the vertices
// phase (or the copier resumed straight into the edges phase of a fresh checkpoint
// dir); it returns ErrNotFound if the document does not exist under that key.
type Source interface {
	QueryPage(ctx context.Context, sql string, cont *string, pageSize int32) (Page, error)
	ReadDoc(ctx context.Context, id, pk string) (*graphmodel.Doc, float64, error)
}

// Dest is what the copier writes to. Upsert must be idempotent (it backs UpsertItem
// in the real adapter), since a crash can replay the page currently in flight.
type Dest interface {
	Upsert(ctx context.Context, pk string, doc []byte) (float64, error)
}

// DanglingPolicy controls what happens to an edge whose endpoint cannot be resolved
// to a new partition key (the endpoint document does not exist, or does not carry
// every property the new key needs).
type DanglingPolicy int

const (
	// DanglingSkip drops the edge, recording it in dangling.ndjson. This is the
	// default: a dangling edge is evidence of already-inconsistent source data, and
	// letting one bad edge abort an otherwise good migration is rarely what an
	// operator wants.
	DanglingSkip DanglingPolicy = iota
	// DanglingFail aborts the run the first time an edge cannot be resolved.
	DanglingFail
)

// CopyOptions configures one Copier.Run.
type CopyOptions struct {
	Transform     TransformOptions
	CheckpointDir string

	// DryRun performs no writes of any kind: no upserts, and no checkpoint directory
	// is created. It processes up to DryRunLimit pages per phase (0 means all pages)
	// and reports the counts a real run would produce.
	DryRun      bool
	DryRunLimit int

	Workers  int   // default 8
	PageSize int32 // default 500

	// MaxRUPerSec caps the combined read+write RU rate the copier spends against the
	// account. 0 means unlimited.
	MaxRUPerSec float64

	Dangling DanglingPolicy
	Progress io.Writer // may be nil

	// SourceFP, DestFP fingerprint the source and destination containers (e.g.
	// "account/db/container") for the checkpoint compatibility check.
	SourceFP, DestFP string

	// Now is the clock the copier reads for RU pacing and checkpoint timestamps.
	// Defaults to time.Now; tests inject a fake one.
	Now func() time.Time
}

// Copier drives a paged, checkpointed, rate-limited copy of a source container into a
// destination container, re-keying every document along the way.
type Copier struct {
	src Source
	dst Dest
	opt CopyOptions
}

// NewCopier builds a Copier, applying defaults for zero-valued Workers/PageSize/Now.
func NewCopier(src Source, dst Dest, opt CopyOptions) *Copier {
	if opt.Workers <= 0 {
		opt.Workers = 8
	}
	if opt.PageSize <= 0 {
		opt.PageSize = 500
	}
	if opt.Now == nil {
		opt.Now = time.Now
	}
	return &Copier{src: src, dst: dst, opt: opt}
}

// Summary is what a Run produces, whether it finished, was cancelled, or (on
// DanglingFail) aborted partway through.
type Summary struct {
	Vertices   int64         `json:"vertices"`
	Edges      int64         `json:"edges"`
	Dangling   int64         `json:"dangling"`
	Retried429 int64         `json:"retried429"`
	ReadRU     float64       `json:"readRu"`
	WriteRU    float64       `json:"writeRu"`
	Elapsed    time.Duration `json:"elapsedNs"`
	// Phase is where the run ended up: "vertices", "edges", or "done".
	Phase  string `json:"phase"`
	DryRun bool   `json:"dryRun"`
}

// Text writes a human-readable summary.
func (s *Summary) Text(w io.Writer) {
	t := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	label := "Migration summary"
	if s.DryRun {
		label = "Migration summary (dry run — no writes)"
	}
	fmt.Fprintf(t, "%s\n", label)
	fmt.Fprintf(t, "Phase\t%s\n", s.Phase)
	fmt.Fprintf(t, "Vertices\t%d\n", s.Vertices)
	fmt.Fprintf(t, "Edges\t%d\n", s.Edges)
	fmt.Fprintf(t, "Dangling edges\t%d\n", s.Dangling)
	fmt.Fprintf(t, "429 retries\t%d\n", s.Retried429)
	fmt.Fprintf(t, "Read RU\t%.1f\n", s.ReadRU)
	fmt.Fprintf(t, "Write RU\t%.1f\n", s.WriteRU)
	fmt.Fprintf(t, "Elapsed\t%s\n", s.Elapsed.Round(time.Millisecond))
	t.Flush()
}

// JSON writes the summary as JSON.
func (s *Summary) JSON(w io.Writer) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(s)
}

const (
	vertexSQL = "SELECT * FROM c WHERE NOT IS_DEFINED(c._isEdge)"
	edgeSQL   = "SELECT * FROM c WHERE IS_DEFINED(c._isEdge)"
)

// upsertItem is one document queued for a worker in upsertBatch.
type upsertItem struct {
	pk  string
	doc []byte
}

// Run copies the source container into the destination, resuming from
// opt.CheckpointDir if a compatible checkpoint is there.
func (c *Copier) Run(ctx context.Context) (*Summary, error) {
	start := c.opt.Now()
	sum := &Summary{DryRun: c.opt.DryRun}
	lim := newLimiter(c.opt.MaxRUPerSec, c.opt.Now)

	thisRun := &Checkpoint{
		Version:       1,
		SourceFP:      c.opt.SourceFP,
		DestFP:        c.opt.DestFP,
		KeySpec:       c.opt.Transform.Key.String(),
		TransformHash: TransformHash(c.opt.Transform),
		PageSize:      c.opt.PageSize,
	}

	var (
		cp      *Checkpoint
		keymap  *KeyMap
		dlog    *DanglingLog
		memKeys map[string]string
	)

	if c.opt.DryRun {
		memKeys = make(map[string]string)
		cp = &Checkpoint{Phase: "vertices"}
	} else {
		existing, err := LoadCheckpoint(c.opt.CheckpointDir)
		if err != nil {
			return nil, err
		}
		if existing != nil {
			if err := existing.Compatible(thisRun); err != nil {
				return nil, err
			}
			cp = existing
		} else {
			cp = thisRun
			cp.Phase = "vertices"
			cp.StartTS = start.Unix()
		}

		if cp.Phase == "done" {
			sum.Vertices, sum.Edges, sum.Dangling = cp.VerticesCopied, cp.EdgesCopied, cp.EdgesDangling
			sum.Phase = "done"
			sum.Elapsed = c.opt.Now().Sub(start)
			return sum, nil
		}

		km, err := OpenKeyMap(c.opt.CheckpointDir)
		if err != nil {
			return nil, err
		}
		keymap = km
		defer keymap.Close()

		dl, err := OpenDanglingLog(c.opt.CheckpointDir)
		if err != nil {
			return nil, err
		}
		dlog = dl
		defer dlog.Close()
	}

	getKey := func(id string) (string, bool) {
		if c.opt.DryRun {
			v, ok := memKeys[id]
			return v, ok
		}
		return keymap.Get(id)
	}
	putKeys := func(entries []KeyEntry) error {
		if len(entries) == 0 {
			return nil
		}
		if c.opt.DryRun {
			for _, e := range entries {
				memKeys[e.ID] = e.Key
			}
			return nil
		}
		if err := keymap.Append(entries); err != nil {
			return err
		}
		return keymap.Sync()
	}
	recordDangling := func(e DanglingEntry) error {
		sum.Dangling++
		if c.opt.DryRun {
			return nil
		}
		cp.EdgesDangling++
		if err := dlog.Append(e); err != nil {
			return err
		}
		return dlog.Sync()
	}
	progress := func(format string, args ...any) {
		if c.opt.Progress != nil {
			fmt.Fprintf(c.opt.Progress, format+"\n", args...)
		}
	}
	saveCheckpoint := func() error {
		if c.opt.DryRun {
			return nil
		}
		cp.UpdatedAt = c.opt.Now()
		return cp.Save(c.opt.CheckpointDir)
	}
	abort := func(phase string, err error) (*Summary, error) {
		sum.Phase = phase
		sum.Elapsed = c.opt.Now().Sub(start)
		return sum, err
	}

	vertexLimitHit := false
	edgeLimitHit := false

	if cp.Phase == "vertices" {
		cont := cp.Continuation
		pages := 0
		for {
			if err := ctx.Err(); err != nil {
				return abort("vertices", err)
			}
			if c.opt.DryRun && c.opt.DryRunLimit > 0 && pages >= c.opt.DryRunLimit {
				vertexLimitHit = true
				break
			}

			page, err := c.src.QueryPage(ctx, vertexSQL, cont, c.opt.PageSize)
			sum.ReadRU += page.ChargeRU
			if err != nil {
				return abort("vertices", fmt.Errorf("query vertices: %w", err))
			}

			var outs []VertexOut
			var entries []KeyEntry
			for _, d := range page.Docs {
				vout, derr := TransformVertex(d, c.opt.Transform)
				if derr != nil {
					if c.opt.Dangling == DanglingFail {
						return abort("vertices", fmt.Errorf("underivable vertex %s: %w", d.ID, derr))
					}
					if err := recordDangling(DanglingEntry{EdgeID: d.ID, Reason: "underivable-vertex"}); err != nil {
						return abort("vertices", err)
					}
					progress("  skip vertex %s: %v", d.ID, derr)
					continue
				}
				outs = append(outs, vout)
				entries = append(entries, KeyEntry{ID: vout.ID, Key: vout.NewKey})
			}

			if !c.opt.DryRun {
				items := make([]upsertItem, len(outs))
				for i, v := range outs {
					items[i] = upsertItem{pk: v.NewKey, doc: v.Doc}
				}
				n, ru, retried, err := c.upsertBatch(ctx, lim, items)
				sum.Vertices += n
				sum.WriteRU += ru
				sum.Retried429 += retried
				if err != nil {
					return abort("vertices", err)
				}
				if err := putKeys(entries); err != nil {
					return abort("vertices", err)
				}
				cp.VerticesCopied += n
				cp.RUConsumed += page.ChargeRU + ru
				cp.Continuation = page.Continuation
				cp.Phase = "vertices"
				if err := saveCheckpoint(); err != nil {
					return abort("vertices", err)
				}
			} else {
				sum.Vertices += int64(len(outs))
				if err := putKeys(entries); err != nil {
					return abort("vertices", err)
				}
			}

			progress("vertices: %d copied", sum.Vertices)
			cont = page.Continuation
			pages++
			if cont == nil {
				break
			}
		}

		if !vertexLimitHit && !c.opt.DryRun {
			cp.Phase = "edges"
			cp.Continuation = nil
			if err := saveCheckpoint(); err != nil {
				return abort("edges", err)
			}
		}
	}

	if c.opt.DryRun || cp.Phase == "edges" {
		cont := cp.Continuation
		pages := 0
		for {
			if err := ctx.Err(); err != nil {
				return abort("edges", err)
			}
			if c.opt.DryRun && c.opt.DryRunLimit > 0 && pages >= c.opt.DryRunLimit {
				edgeLimitHit = true
				break
			}

			page, err := c.src.QueryPage(ctx, edgeSQL, cont, c.opt.PageSize)
			sum.ReadRU += page.ChargeRU
			if err != nil {
				return abort("edges", fmt.Errorf("query edges: %w", err))
			}

			var items []upsertItem
			for _, d := range page.Docs {
				srcKey, ok := getKey(d.VertexID)
				if !ok {
					oldPK, _, _ := d.Prop(c.opt.Transform.SourcePKProp)
					resolved, rerr := c.resolveEndpoint(ctx, lim, d.VertexID, oldPK, &sum.ReadRU, &sum.Retried429)
					if rerr != nil {
						if errors.Is(rerr, ErrNotFound) || errors.Is(rerr, errUnderivable) {
							if c.opt.Dangling == DanglingFail {
								return abort("edges", fmt.Errorf("edge %s: source vertex %s: %w", d.ID, d.VertexID, rerr))
							}
							if err := recordDangling(DanglingEntry{EdgeID: d.ID, Reason: "missing-source"}); err != nil {
								return abort("edges", err)
							}
							continue
						}
						return abort("edges", fmt.Errorf("edge %s: resolve source %s: %w", d.ID, d.VertexID, rerr))
					}
					srcKey = resolved
					if err := putKeys([]KeyEntry{{ID: d.VertexID, Key: srcKey}}); err != nil {
						return abort("edges", err)
					}
				}

				sinkOldPK, _ := d.SinkPartitionValue()
				sinkKey, ok := getKey(d.Sink)
				if !ok {
					resolved, rerr := c.resolveEndpoint(ctx, lim, d.Sink, sinkOldPK, &sum.ReadRU, &sum.Retried429)
					if rerr != nil {
						if errors.Is(rerr, ErrNotFound) || errors.Is(rerr, errUnderivable) {
							if c.opt.Dangling == DanglingFail {
								return abort("edges", fmt.Errorf("edge %s: sink vertex %s: %w", d.ID, d.Sink, rerr))
							}
							if err := recordDangling(DanglingEntry{EdgeID: d.ID, Reason: "missing-sink", Sink: d.Sink, SinkPartition: sinkOldPK}); err != nil {
								return abort("edges", err)
							}
							continue
						}
						return abort("edges", fmt.Errorf("edge %s: resolve sink %s: %w", d.ID, d.Sink, rerr))
					}
					sinkKey = resolved
					if err := putKeys([]KeyEntry{{ID: d.Sink, Key: sinkKey}}); err != nil {
						return abort("edges", err)
					}
				}

				eb, terr := TransformEdge(d, srcKey, sinkKey, c.opt.Transform)
				if terr != nil {
					return abort("edges", fmt.Errorf("edge %s: %w", d.ID, terr))
				}
				if c.opt.DryRun {
					sum.Edges++
					continue
				}
				items = append(items, upsertItem{pk: srcKey, doc: eb})
			}

			if !c.opt.DryRun {
				n, ru, retried, err := c.upsertBatch(ctx, lim, items)
				sum.Edges += n
				sum.WriteRU += ru
				sum.Retried429 += retried
				if err != nil {
					return abort("edges", err)
				}
				cp.EdgesCopied += n
				cp.RUConsumed += page.ChargeRU + ru
				cp.Continuation = page.Continuation
				cp.Phase = "edges"
				if err := saveCheckpoint(); err != nil {
					return abort("edges", err)
				}
			}

			progress("edges: %d copied, %d dangling", sum.Edges, sum.Dangling)
			cont = page.Continuation
			pages++
			if cont == nil {
				break
			}
		}
	}

	switch {
	case edgeLimitHit:
		sum.Phase = "edges"
	case vertexLimitHit:
		sum.Phase = "vertices"
	case c.opt.DryRun:
		sum.Phase = "done"
	default:
		cp.Phase = "done"
		cp.Continuation = nil
		if err := saveCheckpoint(); err != nil {
			return abort("done", err)
		}
		sum.Phase = "done"
	}
	sum.Elapsed = c.opt.Now().Sub(start)
	return sum, nil
}

// resolveEndpoint fetches a vertex not seen during the vertices phase and derives its
// new key, for an edge endpoint the keymap has no entry for.
func (c *Copier) resolveEndpoint(ctx context.Context, lim *limiter, id, oldPK string, readRU *float64, retried *int64) (string, error) {
	doc, ru, err := c.readDocWithRetry(ctx, lim, id, oldPK, retried)
	*readRU += ru
	if err != nil {
		return "", err
	}
	key, derr := c.opt.Transform.Key.Derive(doc)
	if derr != nil {
		return "", fmt.Errorf("%w: %v", errUnderivable, derr)
	}
	return key, nil
}

const maxRetries = 5

// jitterSrc is seeded deterministically (not from wall-clock time) so retry backoff,
// and therefore test behavior, is reproducible.
var (
	jitterMu  sync.Mutex
	jitterSrc = rand.New(rand.NewSource(1))
)

func jitter(attempt int) time.Duration {
	jitterMu.Lock()
	defer jitterMu.Unlock()
	return time.Duration(jitterSrc.Intn(20)+attempt) * time.Millisecond
}

// upsertBatch fans upserts for one page out across opt.Workers goroutines, paced by
// lim and retried on throttling. It returns as soon as every item has been attempted;
// on the first non-throttling error it stops queuing new work but still drains
// in-flight results, so the counts it returns are accurate for whatever did commit.
func (c *Copier) upsertBatch(ctx context.Context, lim *limiter, items []upsertItem) (n int64, ru float64, retried int64, err error) {
	if len(items) == 0 {
		return 0, 0, 0, nil
	}
	workers := c.opt.Workers
	if workers > len(items) {
		workers = len(items)
	}
	if workers < 1 {
		workers = 1
	}

	type result struct {
		ru  float64
		err error
	}
	work := make(chan upsertItem)
	results := make(chan result, len(items))
	var wg sync.WaitGroup
	var retriedCount int64

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := range work {
				chg, uerr := c.upsertWithRetry(ctx, lim, it.pk, it.doc, &retriedCount)
				results <- result{chg, uerr}
			}
		}()
	}
	go func() {
		defer close(work)
		for _, it := range items {
			select {
			case work <- it:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()

	var firstErr error
	for r := range results {
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
			}
			continue
		}
		n++
		ru += r.ru
	}
	return n, ru, atomic.LoadInt64(&retriedCount), firstErr
}

func (c *Copier) upsertWithRetry(ctx context.Context, lim *limiter, pk string, doc []byte, retried *int64) (float64, error) {
	if err := lim.wait(ctx); err != nil {
		return 0, err
	}
	backoff := 50 * time.Millisecond
	for attempt := 0; attempt < maxRetries; attempt++ {
		chg, err := c.dst.Upsert(ctx, pk, doc)
		if err == nil {
			lim.debit(chg)
			return chg, nil
		}
		var te *ThrottledError
		if !errors.As(err, &te) {
			return 0, err
		}
		atomic.AddInt64(retried, 1)
		wait := te.RetryAfter
		if wait <= 0 {
			wait = backoff
		}
		wait += jitter(attempt)
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(wait):
		}
		backoff *= 2
		if err := lim.wait(ctx); err != nil {
			return 0, err
		}
	}
	return 0, fmt.Errorf("upsert %s: exceeded retry limit", pk)
}

func (c *Copier) readDocWithRetry(ctx context.Context, lim *limiter, id, pk string, retried *int64) (*graphmodel.Doc, float64, error) {
	if err := lim.wait(ctx); err != nil {
		return nil, 0, err
	}
	backoff := 50 * time.Millisecond
	for attempt := 0; attempt < maxRetries; attempt++ {
		doc, ru, err := c.src.ReadDoc(ctx, id, pk)
		if err == nil {
			lim.debit(ru)
			return doc, ru, nil
		}
		if errors.Is(err, ErrNotFound) {
			return nil, ru, err
		}
		var te *ThrottledError
		if !errors.As(err, &te) {
			return nil, ru, err
		}
		atomic.AddInt64(retried, 1)
		wait := te.RetryAfter
		if wait <= 0 {
			wait = backoff
		}
		wait += jitter(attempt)
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case <-time.After(wait):
		}
		backoff *= 2
		if err := lim.wait(ctx); err != nil {
			return nil, 0, err
		}
	}
	return nil, 0, fmt.Errorf("read %s: exceeded retry limit", id)
}
