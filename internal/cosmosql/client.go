// Package cosmosql talks to the document (SQL/NoSQL) plane of a Gremlin Cosmos account.
//
// A Gremlin graph is stored as ordinary Cosmos documents, and the same account serves
// them over the SQL API. That matters because the questions that decide a partition
// strategy — how many documents sit behind each logical partition key, how many edges
// cross a partition boundary — are aggregation questions that Gremlin answers slowly
// and expensively, and SQL answers directly.
package cosmosql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"

	"github.com/jaydeeprvl/cosmoscope/internal/config"
)

// ErrNotFound is returned by ReadDoc when the requested document does not exist (or is
// not visible under the given partition key). It is the one sentinel a caller outside
// this package should compare against with errors.Is; every other azcosmos-specific
// detail (status codes, *azcore.ResponseError) stays inside this package, which is the
// only place azcosmos is imported.
var ErrNotFound = errors.New("document not found")

// ThrottledError signals a Cosmos 429 (request rate too large). RetryAfter is the wait
// Cosmos asked for via the x-ms-retry-after-ms header, when present; it is zero when
// Cosmos did not supply one and the caller should pick its own backoff.
type ThrottledError struct {
	RetryAfter time.Duration
}

func (e *ThrottledError) Error() string {
	return fmt.Sprintf("throttled (429): retry after %s", e.RetryAfter)
}

// translateErr maps an azcosmos error into one of this package's sentinels
// (ErrNotFound, *ThrottledError) when it recognizes the underlying HTTP status; any
// other error is returned unwrapped.
func translateErr(err error) error {
	if err == nil {
		return nil
	}
	var respErr *azcore.ResponseError
	if !errors.As(err, &respErr) {
		return err
	}
	switch respErr.StatusCode {
	case 404:
		return ErrNotFound
	case 429:
		return &ThrottledError{RetryAfter: retryAfter(respErr)}
	default:
		return err
	}
}

// retryAfter reads the wait Cosmos asked for out of a throttled response, preferring
// the Cosmos-specific millisecond header over the standard HTTP one (in seconds).
func retryAfter(respErr *azcore.ResponseError) time.Duration {
	if respErr == nil || respErr.RawResponse == nil {
		return 0
	}
	h := respErr.RawResponse.Header
	if ms := h.Get("x-ms-retry-after-ms"); ms != "" {
		if n, err := strconv.Atoi(ms); err == nil {
			return time.Duration(n) * time.Millisecond
		}
	}
	if s := h.Get("Retry-After"); s != "" {
		if n, err := strconv.Atoi(s); err == nil {
			return time.Duration(n) * time.Second
		}
	}
	return 0
}

type Client struct {
	container *azcosmos.ContainerClient
	cfg       *config.Config
}

func Dial(cfg *config.Config) (*Client, error) {
	cred, err := azcosmos.NewKeyCredential(cfg.Key)
	if err != nil {
		return nil, fmt.Errorf("build key credential: %w", err)
	}
	client, err := azcosmos.NewClientWithKey(cfg.SQLURL(), cred, nil)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", cfg.SQLURL(), err)
	}
	container, err := client.NewContainer(cfg.Database, cfg.Graph)
	if err != nil {
		return nil, fmt.Errorf("open container %s/%s: %w", cfg.Database, cfg.Graph, err)
	}
	return &Client{container: container, cfg: cfg}, nil
}

// ContainerFacts is the schema and capacity context every other analysis is read against.
type ContainerFacts struct {
	Database          string   `json:"database"`
	Container         string   `json:"container"`
	PartitionKeyPaths []string `json:"partitionKeyPaths"`
	// PartitionKeyProperty is the document property behind the first PK path, e.g.
	// "/tenantId" -> "tenantId". This is what SQL aggregations group by.
	PartitionKeyProperty string `json:"partitionKeyProperty"`
	Hierarchical         bool   `json:"hierarchical"`

	ManualThroughputRU   *int32 `json:"manualThroughputRu,omitempty"`
	AutoscaleMaxRU       *int32 `json:"autoscaleMaxRu,omitempty"`
	ThroughputUnreadable string `json:"throughputUnreadable,omitempty"`

	IndexedPaths  []string `json:"indexedPaths,omitempty"`
	ExcludedPaths []string `json:"excludedPaths,omitempty"`

	IndexingMode      string            `json:"indexingMode,omitempty"`
	IndexingAutomatic *bool             `json:"indexingAutomatic,omitempty"`
	CompositeIndexes  [][]CompositePath `json:"compositeIndexes,omitempty"`
}

// CompositePath is one leg of a composite index: the indexed property path and its
// sort order ("ascending"/"descending"). The Go SDK does not expose per-path index
// kinds (range/spatial/etc.), only this composite-index shape.
type CompositePath struct {
	Path  string
	Order string
}

// Facts reads the container definition and its throughput settings.
func (c *Client) Facts(ctx context.Context) (*ContainerFacts, error) {
	resp, err := c.container.Read(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("read container: %w", err)
	}
	props := resp.ContainerProperties
	f := &ContainerFacts{
		Database:          c.cfg.Database,
		Container:         c.cfg.Graph,
		PartitionKeyPaths: props.PartitionKeyDefinition.Paths,
		Hierarchical:      len(props.PartitionKeyDefinition.Paths) > 1,
	}
	if len(f.PartitionKeyPaths) > 0 {
		f.PartitionKeyProperty = propertyFromPath(f.PartitionKeyPaths[0])
	}
	if props.IndexingPolicy != nil {
		ip := props.IndexingPolicy
		for _, p := range ip.IncludedPaths {
			f.IndexedPaths = append(f.IndexedPaths, p.Path)
		}
		for _, p := range ip.ExcludedPaths {
			f.ExcludedPaths = append(f.ExcludedPaths, p.Path)
		}
		f.IndexingMode = string(ip.IndexingMode)
		automatic := ip.Automatic
		f.IndexingAutomatic = &automatic
		for _, group := range ip.CompositeIndexes {
			var paths []CompositePath
			for _, c := range group {
				paths = append(paths, CompositePath{Path: c.Path, Order: string(c.Order)})
			}
			f.CompositeIndexes = append(f.CompositeIndexes, paths)
		}
	}

	// Throughput may live on the database instead of the container (shared throughput),
	// in which case this read fails. That is informative, not fatal.
	if tp, err := c.container.ReadThroughput(ctx, nil); err != nil {
		f.ThroughputUnreadable = err.Error()
	} else {
		if manual, ok := tp.ThroughputProperties.ManualThroughput(); ok {
			v := int32(manual)
			f.ManualThroughputRU = &v
		}
		if auto, ok := tp.ThroughputProperties.AutoscaleMaxThroughput(); ok {
			v := int32(auto)
			f.AutoscaleMaxRU = &v
		}
	}
	return f, nil
}

// MaxRU is the ceiling the container can burn before throttling, whichever way it is
// provisioned. Zero means it could not be determined.
func (f *ContainerFacts) MaxRU() int32 {
	switch {
	case f.AutoscaleMaxRU != nil:
		return *f.AutoscaleMaxRU
	case f.ManualThroughputRU != nil:
		return *f.ManualThroughputRU
	default:
		return 0
	}
}

// QueryResult is the outcome of a cross-partition SQL query.
type QueryResult struct {
	Rows     []json.RawMessage
	ChargeRU float64
	Pages    int
}

// Query runs a cross-partition SQL query, paging until exhausted or maxRows is reached.
// maxRows <= 0 means read everything.
func (c *Client) Query(ctx context.Context, sql string, maxRows int) (*QueryResult, error) {
	pager := c.container.NewQueryItemsPager(sql, azcosmos.NewPartitionKey(), nil)
	out := &QueryResult{}
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return out, fmt.Errorf("query %q: %w", sql, err)
		}
		out.Pages++
		out.ChargeRU += float64(page.RequestCharge)
		for _, item := range page.Items {
			out.Rows = append(out.Rows, json.RawMessage(item))
			if maxRows > 0 && len(out.Rows) >= maxRows {
				return out, nil
			}
		}
	}
	return out, nil
}

// QueryInto runs a query and unmarshals every row into a slice of T.
func QueryInto[T any](ctx context.Context, c *Client, sql string, maxRows int) ([]T, float64, error) {
	res, err := c.Query(ctx, sql, maxRows)
	if err != nil {
		return nil, res.ChargeRU, err
	}
	out := make([]T, 0, len(res.Rows))
	for _, row := range res.Rows {
		var v T
		if err := json.Unmarshal(row, &v); err != nil {
			return nil, res.ChargeRU, fmt.Errorf("decode row %s: %w", string(row), err)
		}
		out = append(out, v)
	}
	return out, res.ChargeRU, nil
}

// QueryPage runs a single page of sql against every partition (cross-partition), for
// callers that need to drive their own paging loop rather than exhaust the query in
// one call (see Query). cont is nil for the first page and should be the previously
// returned continuation token thereafter; a nil returned continuation means the query
// is exhausted.
func (c *Client) QueryPage(ctx context.Context, sql string, cont *string, pageSize int32) ([]json.RawMessage, *string, float64, error) {
	pager := c.container.NewQueryItemsPager(sql, azcosmos.NewPartitionKey(), &azcosmos.QueryOptions{
		ContinuationToken: cont,
		PageSizeHint:      pageSize,
	})
	page, err := pager.NextPage(ctx)
	if err != nil {
		return nil, nil, 0, translateErr(err)
	}
	docs := make([]json.RawMessage, len(page.Items))
	for i, item := range page.Items {
		docs[i] = json.RawMessage(item)
	}
	return docs, page.ContinuationToken, float64(page.RequestCharge), nil
}

// Upsert creates or replaces doc in the given logical partition. It is idempotent
// (UpsertItem), so a caller may safely retry or replay it after a crash.
func (c *Client) Upsert(ctx context.Context, pk string, doc []byte) (float64, error) {
	resp, err := c.container.UpsertItem(ctx, azcosmos.NewPartitionKeyString(pk), doc, &azcosmos.ItemOptions{
		EnableContentResponseOnWrite: false,
	})
	if err != nil {
		return 0, translateErr(err)
	}
	return float64(resp.RequestCharge), nil
}

// ReadDoc point-reads a single document by id and partition key. It returns
// ErrNotFound (comparable with errors.Is) when the document does not exist under that
// key, and a *ThrottledError when Cosmos responded 429.
func (c *Client) ReadDoc(ctx context.Context, id, pk string) ([]byte, float64, error) {
	resp, err := c.container.ReadItem(ctx, azcosmos.NewPartitionKeyString(pk), id, nil)
	if err != nil {
		return nil, 0, translateErr(err)
	}
	return resp.Value, float64(resp.RequestCharge), nil
}

// propertyFromPath turns a partition key path like "/tenantId" into "tenantId".
// Nested paths ("/meta/tenantId") become a dotted accessor ("meta.tenantId").
func propertyFromPath(path string) string {
	prop := ""
	for i, seg := range splitPath(path) {
		if i > 0 {
			prop += "."
		}
		prop += seg
	}
	return prop
}

func splitPath(path string) []string {
	var segs []string
	cur := ""
	for _, r := range path {
		if r == '/' {
			if cur != "" {
				segs = append(segs, cur)
				cur = ""
			}
			continue
		}
		cur += string(r)
	}
	if cur != "" {
		segs = append(segs, cur)
	}
	return segs
}
