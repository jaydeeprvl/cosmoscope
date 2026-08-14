// Package gremlinx wraps the TinkerPop Go driver with the Cosmos-specific bits that
// matter for cost analysis: the RU charge and server timings Cosmos returns as status
// attributes on every response, and the executionProfile() step that exposes per-step
// partition fan-out.
package gremlinx

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	gremlingo "github.com/apache/tinkerpop/gremlin-go/v3/driver"

	"github.com/jaydeeprvl/cosmoscope/internal/config"
)

// Client is a connection to the Gremlin plane of a Cosmos account.
type Client struct {
	conn *gremlingo.DriverRemoteConnection
	cfg  *config.Config
}

// Dial opens the websocket connection. Cosmos authenticates with the resource path as
// the username and the account key as the password.
func Dial(cfg *config.Config) (*Client, error) {
	conn, err := gremlingo.NewDriverRemoteConnection(cfg.GremlinURL(),
		func(s *gremlingo.DriverRemoteConnectionSettings) {
			s.TraversalSource = "g"
			s.AuthInfo = gremlingo.BasicAuthInfo(cfg.GremlinUsername(), cfg.Key)
			s.LogVerbosity = gremlingo.Warning
			s.ConnectionTimeout = 60 * time.Second
			// Cosmos serves large profile payloads; give the reader room.
			s.ReadBufferSize = 1 << 20
		})
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", cfg.GremlinURL(), err)
	}
	return &Client{conn: conn, cfg: cfg}, nil
}

func (c *Client) Close() {
	if c.conn != nil {
		c.conn.Close()
	}
}

// Response is one executed traversal plus everything Cosmos told us about its cost.
type Response struct {
	Query    string
	Results  []*gremlingo.Result
	Wall     time.Duration
	Charge   RUCharge
	RawAttrs map[string]any
}

// RUCharge holds the billing and timing signals Cosmos attaches to a response.
type RUCharge struct {
	// TotalRU is the request charge for the whole traversal. This is the number that
	// turns into money and into 429s.
	TotalRU float64
	// ServerTimeMS is Cosmos-side execution time, excluding network.
	ServerTimeMS float64
	StatusCode   int
	ActivityID   string
	// RetryAfterMS is non-zero only when the request was throttled (429).
	RetryAfterMS float64
}

// Throttled reports whether Cosmos rejected the request for exceeding provisioned RU/s.
func (r RUCharge) Throttled() bool { return r.StatusCode == 429 || r.RetryAfterMS > 0 }

// Submit runs a raw traversal string and captures its cost.
func (c *Client) Submit(query string) (*Response, error) {
	start := time.Now()
	rs, err := c.conn.Submit(query)
	if err != nil {
		return nil, fmt.Errorf("submit %q: %w", truncate(query, 120), err)
	}
	results, err := rs.All()
	wall := time.Since(start)
	attrs := rs.GetStatusAttributes()

	resp := &Response{
		Query:    query,
		Results:  results,
		Wall:     wall,
		Charge:   parseCharge(attrs),
		RawAttrs: attrs,
	}
	if err != nil {
		// A throttled or failed request still carries a charge worth reporting, so
		// return the response alongside the error rather than discarding it.
		return resp, fmt.Errorf("execute %q: %w", truncate(query, 120), err)
	}
	return resp, nil
}

// Profile appends .executionProfile() to a traversal and returns the parsed plan.
// This is the step that reveals which parts of a query fan out across partitions.
func (c *Client) Profile(query string) (*Response, *Plan, error) {
	resp, err := c.Submit(withExecutionProfile(query))
	if err != nil {
		return resp, nil, err
	}
	plan, err := parsePlan(resp.Results)
	if err != nil {
		return resp, nil, fmt.Errorf("parse execution profile: %w", err)
	}
	return resp, plan, nil
}

// withExecutionProfile appends the profiling step, tolerating a trailing semicolon.
func withExecutionProfile(query string) string {
	q := strings.TrimSpace(query)
	q = strings.TrimSuffix(q, ";")
	if strings.HasSuffix(q, ".executionProfile()") {
		return q
	}
	return q + ".executionProfile()"
}

// parseCharge pulls the Cosmos headers out of the Gremlin status attributes. Some
// server versions nest them one level deep, so look through nested maps too.
func parseCharge(attrs map[string]any) RUCharge {
	get := func(keys ...string) (any, bool) {
		for _, k := range keys {
			if v, ok := attrs[k]; ok {
				return v, true
			}
		}
		for _, v := range attrs {
			nested, ok := v.(map[string]any)
			if !ok {
				continue
			}
			for _, k := range keys {
				if nv, ok := nested[k]; ok {
					return nv, true
				}
			}
		}
		return nil, false
	}

	var c RUCharge
	if v, ok := get("x-ms-total-request-charge", "x-ms-request-charge"); ok {
		c.TotalRU = toFloat(v)
	}
	if v, ok := get("x-ms-total-server-time-ms", "x-ms-server-time-ms"); ok {
		c.ServerTimeMS = toFloat(v)
	}
	if v, ok := get("x-ms-status-code"); ok {
		c.StatusCode = int(toFloat(v))
	}
	if v, ok := get("x-ms-retry-after-ms"); ok {
		c.RetryAfterMS = toFloat(v)
	}
	if v, ok := get("x-ms-activity-id"); ok {
		c.ActivityID = fmt.Sprint(v)
	}
	return c
}

func toFloat(v any) float64 {
	switch t := v.(type) {
	case float64:
		return t
	case float32:
		return float64(t)
	case int:
		return float64(t)
	case int32:
		return float64(t)
	case int64:
		return float64(t)
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(t), 64)
		return f
	default:
		f, _ := strconv.ParseFloat(strings.TrimSpace(fmt.Sprint(v)), 64)
		return f
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
