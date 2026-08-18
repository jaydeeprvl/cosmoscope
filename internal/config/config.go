// Package config loads the Cosmos DB connection settings shared by both data planes.
//
// A Gremlin-API Cosmos account is reachable two ways at once:
//
//	wss://<account>.gremlin.cosmos.azure.com:443/   graph traversals + executionProfile()
//	https://<account>.documents.azure.com:443/      the same graph as raw documents, via SQL
//
// cosmoscope uses both: the Gremlin plane to measure what a traversal costs, and the
// SQL plane to see how the data underneath it is actually distributed.
package config

import (
	"fmt"
	"os"
	"strings"
)

type Config struct {
	Account  string // account name, e.g. "netwrix-graph-prod"
	Key      string // primary or secondary key
	Database string
	Graph    string // graph / container id

	GremlinEndpoint string // override; derived from Account when empty
	SQLEndpoint     string // override; derived from Account when empty
}

// Load reads configuration from the environment. Any value may be overridden by the
// caller afterwards (the CLI flags do this).
func Load() *Config {
	c := &Config{
		Account:         os.Getenv("COSMOS_ACCOUNT"),
		Key:             os.Getenv("COSMOS_KEY"),
		Database:        os.Getenv("COSMOS_DATABASE"),
		Graph:           os.Getenv("COSMOS_GRAPH"),
		GremlinEndpoint: os.Getenv("COSMOS_GREMLIN_ENDPOINT"),
		SQLEndpoint:     os.Getenv("COSMOS_SQL_ENDPOINT"),
	}
	return c
}

func (c *Config) Validate() error {
	var missing []string
	if c.Account == "" && (c.GremlinEndpoint == "" || c.SQLEndpoint == "") {
		missing = append(missing, "COSMOS_ACCOUNT")
	}
	if c.Key == "" {
		missing = append(missing, "COSMOS_KEY")
	}
	if c.Database == "" {
		missing = append(missing, "COSMOS_DATABASE")
	}
	if c.Graph == "" {
		missing = append(missing, "COSMOS_GRAPH")
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required settings: %s", strings.Join(missing, ", "))
	}
	return nil
}

// GremlinURL is the websocket endpoint for traversals.
func (c *Config) GremlinURL() string {
	if c.GremlinEndpoint != "" {
		return c.GremlinEndpoint
	}
	return fmt.Sprintf("wss://%s.gremlin.cosmos.azure.com:443/", c.Account)
}

// SQLURL is the document endpoint for the same account.
func (c *Config) SQLURL() string {
	if c.SQLEndpoint != "" {
		return c.SQLEndpoint
	}
	return fmt.Sprintf("https://%s.documents.azure.com:443/", c.Account)
}

// GremlinUsername is the resource path Cosmos expects as the SASL username.
func (c *Config) GremlinUsername() string {
	return fmt.Sprintf("/dbs/%s/colls/%s", c.Database, c.Graph)
}

// LoadDest reads a migration destination's connection settings from the environment
// (COSMOS_TO_ACCOUNT/KEY/DATABASE/GRAPH/SQL_ENDPOINT), falling back field-by-field to
// src for whatever is not set. This lets an operator point -to-* flags only at what
// differs from the source (commonly just the account and key) without repeating the
// rest. src is read, never mutated.
func LoadDest(src *Config) *Config {
	d := &Config{
		Account:     os.Getenv("COSMOS_TO_ACCOUNT"),
		Key:         os.Getenv("COSMOS_TO_KEY"),
		Database:    os.Getenv("COSMOS_TO_DATABASE"),
		Graph:       os.Getenv("COSMOS_TO_GRAPH"),
		SQLEndpoint: os.Getenv("COSMOS_TO_SQL_ENDPOINT"),
	}
	if src == nil {
		return d
	}
	if d.Account == "" {
		d.Account = src.Account
	}
	if d.Key == "" {
		d.Key = src.Key
	}
	if d.Database == "" {
		d.Database = src.Database
	}
	if d.Graph == "" {
		d.Graph = src.Graph
	}
	if d.SQLEndpoint == "" {
		d.SQLEndpoint = src.SQLEndpoint
	}
	return d
}

// SameContainer reports whether c and o resolve to the same physical container: same
// SQL endpoint, database, and graph. A migration must hard-refuse when this is true —
// copying a container into itself is never the intended operation.
func (c *Config) SameContainer(o *Config) bool {
	if c == nil || o == nil {
		return false
	}
	return c.SQLURL() == o.SQLURL() && c.Database == o.Database && c.Graph == o.Graph
}
