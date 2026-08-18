// Command cosmoscope analyses partitioning and query cost on an Azure Cosmos DB
// Gremlin container, so that a re-partitioning decision can be made from measurements
// rather than intuition.
//
//	cosmoscope doctor                      check connectivity and print container facts
//	cosmoscope skew                        how documents spread over the current key
//	cosmoscope topology                    graph shape and cross-partition edge ratio
//	cosmoscope profile -w workload.yaml    measure RU and fan-out per query
//	cosmoscope candidates                  rank alternative partition keys
//	cosmoscope analyze -w workload.yaml    all of the above, plus findings and projection
//	cosmoscope migrate copy                copy a container into another, re-keying it
//	cosmoscope migrate check               compare a source and copied destination for parity
//	cosmoscope verify -before -after       offline diff of two captured analysis bundles
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jaydeeprvl/cosmoscope/internal/analyze"
	"github.com/jaydeeprvl/cosmoscope/internal/config"
	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
	"github.com/jaydeeprvl/cosmoscope/internal/gremlinx"
	"github.com/jaydeeprvl/cosmoscope/internal/report"
)

const usage = `cosmoscope — Cosmos DB Gremlin partition and query cost analysis

Usage:
  cosmoscope <command> [flags]

Commands:
  doctor        Verify both data planes and print the container definition
  skew          Document distribution across the current partition key
  topology      Graph shape and how much connectivity crosses partitions
  profile       Measure RU cost and partition fan-out for a workload
  candidates    Rank alternative partition keys against the current one
  analyze       Run everything and report findings with a migration projection
  migrate       Copy a container into another, re-keying it (copy, check)
  verify        Offline diff of two captured analysis bundles (before/after a migration)

Connection (environment, or flags below):
  COSMOS_ACCOUNT   COSMOS_KEY   COSMOS_DATABASE   COSMOS_GRAPH

Run 'cosmoscope <command> -h' for the flags of a command.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cmd := os.Args[1]
	args := os.Args[2:]

	var err error
	switch cmd {
	case "doctor":
		err = runDoctor(ctx, args)
	case "skew":
		err = runSkew(ctx, args)
	case "topology":
		err = runTopology(ctx, args)
	case "profile":
		err = runProfile(ctx, args)
	case "candidates":
		err = runCandidates(ctx, args)
	case "analyze", "analyse":
		err = runAnalyze(ctx, args)
	case "migrate":
		err = runMigrate(ctx, args)
	case "verify":
		err = runVerify(ctx, args)
	case "-h", "--help", "help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}

	if err != nil {
		if errors.Is(err, context.Canceled) {
			fmt.Fprintln(os.Stderr, "cancelled")
			os.Exit(130)
		}
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

// commonFlags registers the connection and output flags every command shares.
type commonFlags struct {
	cfg      *config.Config
	jsonOut  bool
	outPath  string
	timeout  time.Duration
	maxParts int
}

func bindCommon(fs *flag.FlagSet) *commonFlags {
	c := &commonFlags{cfg: config.Load()}
	fs.StringVar(&c.cfg.Account, "account", c.cfg.Account, "Cosmos account name")
	fs.StringVar(&c.cfg.Key, "key", c.cfg.Key, "Cosmos account key")
	fs.StringVar(&c.cfg.Database, "database", c.cfg.Database, "database id")
	fs.StringVar(&c.cfg.Graph, "graph", c.cfg.Graph, "graph (container) id")
	fs.BoolVar(&c.jsonOut, "json", false, "emit JSON instead of a text report")
	fs.StringVar(&c.outPath, "out", "", "write the report to a file instead of stdout")
	fs.DurationVar(&c.timeout, "timeout", 10*time.Minute, "overall timeout")
	fs.IntVar(&c.maxParts, "max-partitions", 100000, "cap on logical partitions read during aggregation")
	return c
}

func (c *commonFlags) validate() error { return c.cfg.Validate() }

func (c *commonFlags) writer() (*os.File, func(), error) {
	if c.outPath == "" {
		return os.Stdout, func() {}, nil
	}
	f, err := os.Create(c.outPath)
	if err != nil {
		return nil, nil, fmt.Errorf("create %s: %w", c.outPath, err)
	}
	return f, func() { f.Close() }, nil
}

// emit renders a bundle in whichever form the user asked for.
func (c *commonFlags) emit(b *analyze.Bundle) error {
	w, closeFn, err := c.writer()
	if err != nil {
		return err
	}
	defer closeFn()
	if c.jsonOut {
		return report.JSON(w, b)
	}
	report.Text(w, b)
	if c.outPath != "" {
		fmt.Fprintf(os.Stderr, "report written to %s\n", c.outPath)
	}
	return nil
}

// writeIndexPolicy writes b.IndexAdvice.Recommended verbatim to path (0644) when
// requested and non-empty. It errors only on a write failure — an advice built without
// a workload still gets written, since a system-paths-only policy is a legitimate
// (if minimal) starting point; a stderr note explains why it's minimal rather than
// silently doing less than the flag promised.
func writeIndexPolicy(path string, b *analyze.Bundle) error {
	if path == "" {
		return nil
	}
	if b.IndexAdvice == nil || len(b.IndexAdvice.WorkloadProps) == 0 {
		fmt.Fprintln(os.Stderr,
			"note: no workload query properties available, so the recommended indexing policy "+
				"covers only the partition key and Gremlin system paths (pass -w on analyze for a workload-aware policy)")
	}
	if b.IndexAdvice == nil || len(b.IndexAdvice.Recommended) == 0 {
		fmt.Fprintln(os.Stderr, "note: no indexing advice available; -index-policy-out skipped")
		return nil
	}
	if err := os.WriteFile(path, b.IndexAdvice.Recommended, 0o644); err != nil {
		return fmt.Errorf("write index policy to %s: %w", path, err)
	}
	fmt.Fprintf(os.Stderr, "index policy written to %s\n", path)
	return nil
}

func runDoctor(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ExitOnError)
	c := bindCommon(fs)
	indexPolicyOut := fs.String("index-policy-out", "", "write the recommended indexing policy JSON to this path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := c.validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	fmt.Printf("SQL plane      %s\n", c.cfg.SQLURL())
	sq, err := cosmosql.Dial(c.cfg)
	if err != nil {
		return err
	}
	facts, err := sq.Facts(ctx)
	if err != nil {
		return fmt.Errorf("SQL plane unreachable: %w", err)
	}
	fmt.Printf("               ok — partition key %s\n", strings.Join(facts.PartitionKeyPaths, ", "))

	fmt.Printf("Gremlin plane  %s\n", c.cfg.GremlinURL())
	gc, err := gremlinx.Dial(c.cfg)
	if err != nil {
		return fmt.Errorf("gremlin plane unreachable: %w", err)
	}
	defer gc.Close()
	resp, err := gc.Submit("g.V().limit(1).count()")
	if err != nil {
		return fmt.Errorf("gremlin probe failed: %w", err)
	}
	fmt.Printf("               ok — probe cost %.2f RU\n", resp.Charge.TotalRU)

	b := &analyze.Bundle{Facts: facts, Pricing: analyze.DefaultPricing()}
	// doctor doesn't run the full Analyze() pipeline — it only ever collected Facts —
	// so build the facts-only indexing advice directly rather than restructuring it
	// into a pipeline command just to feed -index-policy-out.
	b.IndexAdvice = analyze.BuildIndexAdvice(facts, nil, nil)
	if err := writeIndexPolicy(*indexPolicyOut, b); err != nil {
		return err
	}
	return c.emit(b)
}

func runSkew(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("skew", flag.ExitOnError)
	c := bindCommon(fs)
	sizeSample := fs.Int("size-sample", 500, "documents to sample for the mean document size (0 to skip)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := c.validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	sq, err := cosmosql.Dial(c.cfg)
	if err != nil {
		return err
	}
	facts, err := sq.Facts(ctx)
	if err != nil {
		return err
	}
	s, err := analyze.Skew(ctx, sq, facts, c.maxParts)
	if err != nil {
		return err
	}
	if *sizeSample > 0 {
		if err := s.EstimateDocBytes(ctx, sq, *sizeSample); err != nil {
			fmt.Fprintf(os.Stderr, "warning: document size sample failed: %v\n", err)
		}
	}
	b := &analyze.Bundle{Facts: facts, Skew: s, Pricing: analyze.DefaultPricing()}
	b.Analyze()
	return c.emit(b)
}

func runTopology(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("topology", flag.ExitOnError)
	c := bindCommon(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := c.validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	sq, err := cosmosql.Dial(c.cfg)
	if err != nil {
		return err
	}
	facts, err := sq.Facts(ctx)
	if err != nil {
		return err
	}
	t, err := analyze.Topology(ctx, sq, facts)
	if err != nil {
		return err
	}
	b := &analyze.Bundle{Facts: facts, Topology: t, Pricing: analyze.DefaultPricing()}
	b.Analyze()
	return c.emit(b)
}

func runProfile(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("profile", flag.ExitOnError)
	c := bindCommon(fs)
	wlPath := fs.String("w", "", "path to a workload YAML file (required)")
	iterations := fs.Int("n", 5, "iterations per query, after a discarded warm-up run")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *wlPath == "" {
		return errors.New("profile requires -w <workload.yaml>")
	}
	if err := c.validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	wl, err := analyze.LoadWorkload(*wlPath)
	if err != nil {
		return err
	}
	sq, err := cosmosql.Dial(c.cfg)
	if err != nil {
		return err
	}
	facts, err := sq.Facts(ctx)
	if err != nil {
		return err
	}
	gc, err := gremlinx.Dial(c.cfg)
	if err != nil {
		return err
	}
	defer gc.Close()

	w := analyze.RunWorkload(gc, wl, *iterations)
	b := &analyze.Bundle{Facts: facts, Workload: w, Pricing: analyze.DefaultPricing()}
	b.Analyze()
	return c.emit(b)
}

func runCandidates(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("candidates", flag.ExitOnError)
	c := bindCommon(fs)
	opt := analyze.DefaultCandidateOptions()
	fs.IntVar(&opt.VertexSample, "vertex-sample", opt.VertexSample, "vertices to sample")
	fs.IntVar(&opt.EdgeSample, "edge-sample", opt.EdgeSample, "edges to sample")
	fs.Float64Var(&opt.MinCoverage, "min-coverage", opt.MinCoverage, "fraction of vertices that must carry a candidate property")
	fs.IntVar(&opt.MinCardinality, "min-cardinality", opt.MinCardinality, "minimum distinct values for a candidate")
	fs.Float64Var(&opt.MaxTopShare, "max-top-share", opt.MaxTopShare, "largest share of the graph one key value may hold")
	fs.BoolVar(&opt.Pairs, "pairs", opt.Pairs, "also score derived two-property composite keys")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := c.validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	sq, err := cosmosql.Dial(c.cfg)
	if err != nil {
		return err
	}
	facts, err := sq.Facts(ctx)
	if err != nil {
		return err
	}
	cand, err := analyze.Candidates(ctx, sq, facts, opt)
	if err != nil {
		return err
	}
	b := &analyze.Bundle{Facts: facts, Candidates: cand, Pricing: analyze.DefaultPricing()}
	b.Analyze()
	return c.emit(b)
}

func runAnalyze(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("analyze", flag.ExitOnError)
	c := bindCommon(fs)
	wlPath := fs.String("w", "", "path to a workload YAML file; without one, query profiling is skipped")
	iterations := fs.Int("n", 5, "iterations per query, after a discarded warm-up run")
	sizeSample := fs.Int("size-sample", 500, "documents to sample for the mean document size (0 to skip)")
	opt := analyze.DefaultCandidateOptions()
	fs.IntVar(&opt.VertexSample, "vertex-sample", opt.VertexSample, "vertices to sample")
	fs.IntVar(&opt.EdgeSample, "edge-sample", opt.EdgeSample, "edges to sample")
	fs.BoolVar(&opt.Pairs, "pairs", opt.Pairs, "also score derived two-property composite keys")
	pricing := analyze.DefaultPricing()
	fs.Float64Var(&pricing.USDPer100RUPerHour, "price-per-100ru-hour", pricing.USDPer100RUPerHour,
		"USD per 100 RU/s per hour, for the cost projection")
	indexPolicyOut := fs.String("index-policy-out", "", "write the recommended indexing policy JSON to this path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := c.validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	sq, err := cosmosql.Dial(c.cfg)
	if err != nil {
		return err
	}
	facts, err := sq.Facts(ctx)
	if err != nil {
		return err
	}
	b := &analyze.Bundle{Facts: facts, Pricing: pricing}

	step := func(name string, fn func() error) {
		fmt.Fprintf(os.Stderr, "· %s…\n", name)
		if err := fn(); err != nil {
			fmt.Fprintf(os.Stderr, "  %s failed: %v\n", name, err)
		}
	}

	step("partition distribution", func() error {
		s, err := analyze.Skew(ctx, sq, facts, c.maxParts)
		if err != nil {
			return err
		}
		if *sizeSample > 0 {
			if err := s.EstimateDocBytes(ctx, sq, *sizeSample); err != nil {
				fmt.Fprintf(os.Stderr, "  document size sample failed: %v\n", err)
			}
		}
		b.Skew = s
		return nil
	})

	step("graph topology and edge locality", func() error {
		t, err := analyze.Topology(ctx, sq, facts)
		b.Topology = t
		return err
	})

	step("partition key candidates", func() error {
		cand, err := analyze.Candidates(ctx, sq, facts, opt)
		b.Candidates = cand
		return err
	})

	if *wlPath != "" {
		step("query profiling", func() error {
			wl, err := analyze.LoadWorkload(*wlPath)
			if err != nil {
				return err
			}
			gc, err := gremlinx.Dial(c.cfg)
			if err != nil {
				return err
			}
			defer gc.Close()
			b.Workload = analyze.RunWorkload(gc, wl, *iterations)
			return nil
		})
	} else {
		fmt.Fprintln(os.Stderr,
			"· no workload supplied (-w); RU and cost projections need one to be meaningful")
	}

	b.Analyze()
	if err := writeIndexPolicy(*indexPolicyOut, b); err != nil {
		return err
	}
	return c.emit(b)
}
