package config

import (
	"os"
	"testing"
)

// destEnvVars lists every COSMOS_TO_* variable LoadDest reads, so a test can save,
// clear, and restore them around a run without leaking state into other tests.
var destEnvVars = []string{
	"COSMOS_TO_ACCOUNT", "COSMOS_TO_KEY", "COSMOS_TO_DATABASE", "COSMOS_TO_GRAPH", "COSMOS_TO_SQL_ENDPOINT",
}

// withDestEnv clears every COSMOS_TO_* var, sets the ones in env, runs fn, then
// restores whatever was there before the test ran.
func withDestEnv(t *testing.T, env map[string]string, fn func()) {
	t.Helper()
	saved := map[string]string{}
	hadValue := map[string]bool{}
	for _, k := range destEnvVars {
		if v, ok := os.LookupEnv(k); ok {
			saved[k] = v
			hadValue[k] = true
		}
		os.Unsetenv(k)
	}
	t.Cleanup(func() {
		for _, k := range destEnvVars {
			if hadValue[k] {
				os.Setenv(k, saved[k])
			} else {
				os.Unsetenv(k)
			}
		}
	})
	for k, v := range env {
		os.Setenv(k, v)
	}
	fn()
}

func TestLoadDestFallsBackToSourcePerField(t *testing.T) {
	src := &Config{
		Account: "src-account", Key: "src-key", Database: "src-db", Graph: "src-graph",
		SQLEndpoint: "https://src.example/",
	}

	cases := []struct {
		name string
		env  map[string]string
		want Config
	}{
		{
			name: "nothing set, everything falls back",
			env:  map[string]string{},
			want: Config{Account: "src-account", Key: "src-key", Database: "src-db", Graph: "src-graph", SQLEndpoint: "https://src.example/"},
		},
		{
			name: "only account and key overridden",
			env:  map[string]string{"COSMOS_TO_ACCOUNT": "dst-account", "COSMOS_TO_KEY": "dst-key"},
			want: Config{Account: "dst-account", Key: "dst-key", Database: "src-db", Graph: "src-graph", SQLEndpoint: "https://src.example/"},
		},
		{
			name: "every field overridden",
			env: map[string]string{
				"COSMOS_TO_ACCOUNT": "dst-account", "COSMOS_TO_KEY": "dst-key",
				"COSMOS_TO_DATABASE": "dst-db", "COSMOS_TO_GRAPH": "dst-graph",
				"COSMOS_TO_SQL_ENDPOINT": "https://dst.example/",
			},
			want: Config{Account: "dst-account", Key: "dst-key", Database: "dst-db", Graph: "dst-graph", SQLEndpoint: "https://dst.example/"},
		},
		{
			name: "sql endpoint overridden alone",
			env:  map[string]string{"COSMOS_TO_SQL_ENDPOINT": "https://dst.example/"},
			want: Config{Account: "src-account", Key: "src-key", Database: "src-db", Graph: "src-graph", SQLEndpoint: "https://dst.example/"},
		},
	}

	for _, tc := range cases {
		withDestEnv(t, tc.env, func() {
			got := LoadDest(src)
			if got.Account != tc.want.Account || got.Key != tc.want.Key || got.Database != tc.want.Database ||
				got.Graph != tc.want.Graph || got.SQLEndpoint != tc.want.SQLEndpoint {
				t.Errorf("%s: LoadDest = %+v, want %+v", tc.name, got, tc.want)
			}
		})
	}
}

func TestLoadDestDoesNotMutateSource(t *testing.T) {
	src := &Config{Account: "src-account", Key: "src-key", Database: "src-db", Graph: "src-graph"}
	original := *src
	withDestEnv(t, map[string]string{"COSMOS_TO_ACCOUNT": "dst-account"}, func() {
		_ = LoadDest(src)
	})
	if *src != original {
		t.Errorf("LoadDest mutated src: %+v, want %+v", *src, original)
	}
}

func TestLoadDestNilSource(t *testing.T) {
	withDestEnv(t, map[string]string{"COSMOS_TO_ACCOUNT": "dst-account"}, func() {
		got := LoadDest(nil)
		if got.Account != "dst-account" {
			t.Errorf("LoadDest(nil).Account = %q, want dst-account", got.Account)
		}
		if got.Database != "" {
			t.Errorf("LoadDest(nil).Database = %q, want empty (no source to fall back to)", got.Database)
		}
	})
}

func TestSameContainer(t *testing.T) {
	base := &Config{Account: "acct", Database: "db", Graph: "graph"}

	cases := []struct {
		name string
		o    *Config
		want bool
	}{
		{"identical account/db/graph", &Config{Account: "acct", Database: "db", Graph: "graph"}, true},
		{"different database", &Config{Account: "acct", Database: "other-db", Graph: "graph"}, false},
		{"different graph", &Config{Account: "acct", Database: "db", Graph: "other-graph"}, false},
		{"different account", &Config{Account: "other-acct", Database: "db", Graph: "graph"}, false},
		{"nil other", nil, false},
	}
	for _, tc := range cases {
		if got := base.SameContainer(tc.o); got != tc.want {
			t.Errorf("%s: SameContainer = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestSameContainerComparesResolvedSQLURLNotJustAccount(t *testing.T) {
	// Same account name, but an explicit SQLEndpoint override on one side resolves to a
	// different URL — must not be treated as the same container.
	a := &Config{Account: "acct", Database: "db", Graph: "graph"}
	b := &Config{Account: "acct", Database: "db", Graph: "graph", SQLEndpoint: "https://elsewhere.example/"}
	if a.SameContainer(b) {
		t.Error("SameContainer = true for configs whose resolved SQL URLs differ")
	}

	c := &Config{SQLEndpoint: a.SQLURL(), Database: "db", Graph: "graph"}
	if !a.SameContainer(c) {
		t.Error("SameContainer = false for configs whose resolved SQL URLs are equal, via different fields")
	}
}

func TestSameContainerNilReceiver(t *testing.T) {
	var c *Config
	if c.SameContainer(&Config{}) {
		t.Error("SameContainer on a nil receiver = true, want false")
	}
}
