package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/jaydeeprvl/cosmoscope/internal/config"
	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
	"github.com/jaydeeprvl/cosmoscope/internal/migrate"
)

const migrateUsage = `cosmoscope migrate — copy a Gremlin container into another, re-keying its partition key

Usage:
  cosmoscope migrate copy -to-account <account> -key <spec> [flags]
  cosmoscope migrate check -to-account <account> -key <spec> [flags]

Commands:
  copy   Copy the source container into a destination, deriving a new partition key
  check  Compare a source and (already copied) destination container for parity

The source is the -account/-key/-database/-graph connection every other command uses.
The destination is COSMOS_TO_ACCOUNT/KEY/DATABASE/GRAPH/SQL_ENDPOINT in the
environment, or the matching -to-* flags, falling back field-by-field to the source.

Run 'cosmoscope migrate <command> -h' for the flags of a command.
`

func runMigrate(ctx context.Context, args []string) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, migrateUsage)
		return errors.New("migrate requires a subcommand: copy or check")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "copy":
		return runMigrateCopy(ctx, rest)
	case "check":
		return runMigrateCheck(ctx, rest)
	case "-h", "--help", "help":
		fmt.Print(migrateUsage)
		return nil
	default:
		fmt.Fprintf(os.Stderr, "unknown migrate subcommand %q\n\n%s", sub, migrateUsage)
		return errors.New("unknown migrate subcommand")
	}
}

// stringListFlag implements flag.Value for a flag that may be repeated
// (-x=a -x=b) or given once as a comma-separated list (-x=a,b); the two forms may be
// mixed freely.
type stringListFlag []string

func (f *stringListFlag) String() string { return strings.Join(*f, ",") }

func (f *stringListFlag) Set(v string) error {
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			*f = append(*f, part)
		}
	}
	return nil
}

// bindDestFlags registers the -to-* connection flags shared by migrate copy and
// migrate check. Call resolveDestFlags after fs.Parse to apply them.
type destFlags struct {
	account, key, database, graph, sqlEndpoint *string
}

func bindDestFlags(fs *flag.FlagSet) *destFlags {
	return &destFlags{
		account:     fs.String("to-account", "", "destination Cosmos account name"),
		key:         fs.String("to-key", "", "destination Cosmos account key"),
		database:    fs.String("to-database", "", "destination database id"),
		graph:       fs.String("to-graph", "", "destination graph (container) id"),
		sqlEndpoint: fs.String("to-sql-endpoint", "", "destination SQL endpoint override"),
	}
}

// resolve builds the destination config: COSMOS_TO_* environment, falling back
// field-by-field to src, with any explicitly-set -to-* flag applied last so it wins
// over both. It must be called after fs.Parse so src already reflects flag overrides
// to the source connection.
func (d *destFlags) resolve(src *config.Config) *config.Config {
	dst := config.LoadDest(src)
	if *d.account != "" {
		dst.Account = *d.account
	}
	if *d.key != "" {
		dst.Key = *d.key
	}
	if *d.database != "" {
		dst.Database = *d.database
	}
	if *d.graph != "" {
		dst.Graph = *d.graph
	}
	if *d.sqlEndpoint != "" {
		dst.SQLEndpoint = *d.sqlEndpoint
	}
	return dst
}

func parseDanglingPolicy(s string) (migrate.DanglingPolicy, error) {
	switch s {
	case "", "skip":
		return migrate.DanglingSkip, nil
	case "fail":
		return migrate.DanglingFail, nil
	default:
		return 0, fmt.Errorf("invalid -dangling %q: want \"skip\" or \"fail\"", s)
	}
}

// emitSummary renders a migrate.Summary the way commonFlags.emit renders an
// analyze.Bundle: text or JSON, to stdout or -out.
func emitSummary(c *commonFlags, sum *migrate.Summary) error {
	w, closeFn, err := c.writer()
	if err != nil {
		return err
	}
	defer closeFn()
	if c.jsonOut {
		return sum.JSON(w)
	}
	sum.Text(w)
	if c.outPath != "" {
		fmt.Fprintf(os.Stderr, "report written to %s\n", c.outPath)
	}
	return nil
}

// emitCheckReport renders a migrate.CheckReport the same way.
func emitCheckReport(c *commonFlags, r *migrate.CheckReport) error {
	w, closeFn, err := c.writer()
	if err != nil {
		return err
	}
	defer closeFn()
	if c.jsonOut {
		return r.JSON(w)
	}
	r.Text(w)
	if c.outPath != "" {
		fmt.Fprintf(os.Stderr, "report written to %s\n", c.outPath)
	}
	return nil
}

func runMigrateCopy(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("migrate copy", flag.ExitOnError)
	c := bindCommon(fs)
	dest := bindDestFlags(fs)

	keySpecStr := fs.String("key", "", "destination partition key spec, e.g. tenantId+scanId (required)")
	keyProp := fs.String("key-prop", "", "destination property the derived key is written to (default: the destination container's actual partition key property)")
	var dropSuffixes stringListFlag
	fs.Var(&dropSuffixes, "drop-props-suffix", "drop any user property whose name ends with this suffix (repeatable, or comma-separated)")
	dropOldKey := fs.Bool("drop-old-key", false, "remove the source partition key property once the new key is written")

	checkpointDir := fs.String("checkpoint", "", "checkpoint directory (default ./.cosmoscope-copy-<dest-database>-<dest-graph>)")
	restart := fs.Bool("restart", false, "discard any existing checkpoint in the checkpoint directory and start over")
	apply := fs.Bool("apply", false, "perform writes against the destination (default is a dry run)")
	workers := fs.Int("workers", 8, "concurrent upsert workers")
	pageSize := fs.Int("page-size", 500, "documents read per query page")
	maxRU := fs.Float64("max-ru", 0, "cap combined read+write RU/s spent against the account (0 = unlimited)")
	danglingStr := fs.String("dangling", "skip", `policy for edges whose endpoint cannot be resolved: "skip" or "fail"`)
	limit := fs.Int("limit", 0, "dry-run only: cap pages processed per phase (0 = all)")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := c.validate(); err != nil {
		return err
	}
	if strings.TrimSpace(*keySpecStr) == "" {
		return errors.New("migrate copy requires -key <spec>, e.g. -key tenantId+scanId")
	}
	dangling, err := parseDanglingPolicy(*danglingStr)
	if err != nil {
		return err
	}

	destCfg := dest.resolve(c.cfg)
	if err := destCfg.Validate(); err != nil {
		return fmt.Errorf("destination: %w", err)
	}
	if c.cfg.SameContainer(destCfg) {
		return errors.New("source and destination resolve to the same container; migrate copy refuses to copy a container into itself")
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	fmt.Fprintf(os.Stderr, "· dialing source %s/%s/%s…\n", c.cfg.Account, c.cfg.Database, c.cfg.Graph)
	srcSQ, err := cosmosql.Dial(c.cfg)
	if err != nil {
		return fmt.Errorf("dial source: %w", err)
	}
	srcFacts, err := srcSQ.Facts(ctx)
	if err != nil {
		return fmt.Errorf("read source container facts: %w", err)
	}

	fmt.Fprintf(os.Stderr, "· dialing destination %s/%s/%s…\n", destCfg.Account, destCfg.Database, destCfg.Graph)
	dstSQ, err := cosmosql.Dial(destCfg)
	if err != nil {
		return fmt.Errorf("dial destination: %w", err)
	}
	dstFacts, err := dstSQ.Facts(ctx)
	if err != nil {
		return fmt.Errorf("read destination container facts: %w", err)
	}

	if strings.TrimSpace(*keyProp) == "" {
		*keyProp = dstFacts.PartitionKeyProperty
	}
	if *keyProp != dstFacts.PartitionKeyProperty {
		return fmt.Errorf("-key-prop %q does not match the destination container's actual partition key property %q; "+
			"writing to any other property would not be partitioned the way the container is provisioned",
			*keyProp, dstFacts.PartitionKeyProperty)
	}

	keySpec, err := migrate.ParseKeySpec(*keySpecStr, *keyProp)
	if err != nil {
		return err
	}

	if strings.TrimSpace(*checkpointDir) == "" {
		*checkpointDir = fmt.Sprintf("./.cosmoscope-copy-%s-%s", destCfg.Database, destCfg.Graph)
	}
	if *restart {
		if err := os.RemoveAll(*checkpointDir); err != nil {
			return fmt.Errorf("restart: remove checkpoint dir %s: %w", *checkpointDir, err)
		}
	}

	sourceFP := fmt.Sprintf("%s|%s|%s|%s", c.cfg.Account, c.cfg.Database, c.cfg.Graph, strings.Join(srcFacts.PartitionKeyPaths, ","))
	destFP := fmt.Sprintf("%s|%s|%s|%s", destCfg.Account, destCfg.Database, destCfg.Graph, strings.Join(dstFacts.PartitionKeyPaths, ","))

	opt := migrate.CopyOptions{
		Transform: migrate.TransformOptions{
			Key:              keySpec,
			SourcePKProp:     srcFacts.PartitionKeyProperty,
			DropOldKey:       *dropOldKey,
			DropPropSuffixes: dropSuffixes,
		},
		CheckpointDir: *checkpointDir,
		DryRun:        !*apply,
		DryRunLimit:   *limit,
		Workers:       *workers,
		PageSize:      int32(*pageSize),
		MaxRUPerSec:   *maxRU,
		Dangling:      dangling,
		Progress:      os.Stderr,
		SourceFP:      sourceFP,
		DestFP:        destFP,
	}

	if !*apply {
		fmt.Fprintln(os.Stderr, "DRY RUN — no writes will be performed (pass -apply to execute)")
	}

	copier := migrate.NewCopier(migrate.NewCosmosSource(srcSQ), migrate.NewCosmosDest(dstSQ), opt)
	sum, runErr := copier.Run(ctx)
	if sum != nil {
		if emitErr := emitSummary(c, sum); emitErr != nil && runErr == nil {
			runErr = emitErr
		}
	}
	return runErr
}

func runMigrateCheck(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("migrate check", flag.ExitOnError)
	c := bindCommon(fs)
	dest := bindDestFlags(fs)

	keySpecStr := fs.String("key", "", "destination partition key spec (required unless -checkpoint is given)")
	keyProp := fs.String("key-prop", "", "destination property the derived key is written to (default: the destination container's actual partition key property)")
	var dropSuffixes stringListFlag
	fs.Var(&dropSuffixes, "drop-props-suffix", "must match what migrate copy used (repeatable, or comma-separated)")
	dropOldKey := fs.Bool("drop-old-key", false, "must match what migrate copy used")
	checkpointDir := fs.String("checkpoint", "",
		"read the key spec from this migrate-copy checkpoint directory instead of -key/-key-prop, and subtract its recorded dangling edges from the edge-count comparison")
	sample := fs.Int("sample", 200, "documents to sample for deep equivalence checking (0 to skip)")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := c.validate(); err != nil {
		return err
	}

	explicit := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })

	destCfg := dest.resolve(c.cfg)
	if err := destCfg.Validate(); err != nil {
		return fmt.Errorf("destination: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	srcSQ, err := cosmosql.Dial(c.cfg)
	if err != nil {
		return fmt.Errorf("dial source: %w", err)
	}
	srcFacts, err := srcSQ.Facts(ctx)
	if err != nil {
		return fmt.Errorf("read source container facts: %w", err)
	}
	dstSQ, err := cosmosql.Dial(destCfg)
	if err != nil {
		return fmt.Errorf("dial destination: %w", err)
	}

	var (
		keySpec migrate.KeySpec
		cp      *migrate.Checkpoint
	)
	haveCheckpoint := strings.TrimSpace(*checkpointDir) != ""
	if haveCheckpoint {
		if explicit["key"] || explicit["key-prop"] {
			return errors.New("migrate check: -key/-key-prop conflict with -checkpoint; the key spec is read from the checkpoint instead")
		}
		loaded, err := migrate.LoadCheckpoint(*checkpointDir)
		if err != nil {
			return err
		}
		if loaded == nil {
			return fmt.Errorf("no checkpoint found in %s", *checkpointDir)
		}
		cp = loaded
		keySpec, err = migrate.KeySpecFromString(cp.KeySpec)
		if err != nil {
			return fmt.Errorf("checkpoint %s: %w", *checkpointDir, err)
		}
	} else {
		if strings.TrimSpace(*keySpecStr) == "" {
			return errors.New("migrate check requires -key <spec> (or -checkpoint <dir>)")
		}
		if strings.TrimSpace(*keyProp) == "" {
			dstFacts, err := dstSQ.Facts(ctx)
			if err != nil {
				return fmt.Errorf("read destination container facts: %w", err)
			}
			*keyProp = dstFacts.PartitionKeyProperty
		}
		keySpec, err = migrate.ParseKeySpec(*keySpecStr, *keyProp)
		if err != nil {
			return err
		}
	}

	opt := migrate.TransformOptions{
		Key:              keySpec,
		SourcePKProp:     srcFacts.PartitionKeyProperty,
		DropOldKey:       *dropOldKey,
		DropPropSuffixes: dropSuffixes,
	}
	if cp != nil {
		if got := migrate.TransformHash(opt); got != cp.TransformHash {
			return fmt.Errorf("reconstructed transform does not match the checkpoint at %s "+
				"(the -drop-old-key/-drop-props-suffix flags must match what migrate copy was run with)", *checkpointDir)
		}
	}

	fmt.Fprintln(os.Stderr, "· counting documents by label…")
	const vertexSQL = "SELECT c.label AS label, COUNT(1) AS n FROM c WHERE NOT IS_DEFINED(c._isEdge) GROUP BY c.label"
	const edgeSQL = "SELECT c.label AS label, COUNT(1) AS n FROM c WHERE IS_DEFINED(c._isEdge) GROUP BY c.label"

	srcVertexCounts, _, err := cosmosql.QueryInto[migrate.LabelCount](ctx, srcSQ, vertexSQL, 0)
	if err != nil {
		return fmt.Errorf("count source vertices: %w", err)
	}
	dstVertexCounts, _, err := cosmosql.QueryInto[migrate.LabelCount](ctx, dstSQ, vertexSQL, 0)
	if err != nil {
		return fmt.Errorf("count destination vertices: %w", err)
	}
	srcEdgeCounts, _, err := cosmosql.QueryInto[migrate.LabelCount](ctx, srcSQ, edgeSQL, 0)
	if err != nil {
		return fmt.Errorf("count source edges: %w", err)
	}
	dstEdgeCounts, _, err := cosmosql.QueryInto[migrate.LabelCount](ctx, dstSQ, edgeSQL, 0)
	if err != nil {
		return fmt.Errorf("count destination edges: %w", err)
	}

	var danglingTotal int64
	if haveCheckpoint {
		danglingTotal, err = migrate.CountDanglingLog(*checkpointDir)
		if err != nil {
			return fmt.Errorf("read dangling log: %w", err)
		}
	}

	report := &migrate.CheckReport{
		VertexCounts:  migrate.DiffLabelCounts(srcVertexCounts, dstVertexCounts),
		EdgeCounts:    migrate.DiffLabelCounts(srcEdgeCounts, dstEdgeCounts),
		DanglingTotal: danglingTotal,
	}

	if *sample > 0 {
		fmt.Fprintf(os.Stderr, "· sampling %d documents for deep equivalence…\n", *sample)
		checkpointForKeymap := ""
		if haveCheckpoint {
			checkpointForKeymap = *checkpointDir
		}
		if err := sampleCheck(ctx, srcSQ, dstSQ, opt, checkpointForKeymap, *sample, report); err != nil {
			return fmt.Errorf("sampled equivalence check: %w", err)
		}
	}

	if err := emitCheckReport(c, report); err != nil {
		return err
	}
	if !report.OK() {
		return errors.New("copy-integrity check found discrepancies")
	}
	return nil
}

// sampleCheck samples up to n source documents, transforms each the way migrate copy
// would have, and compares it against a point read of the destination under its
// expected (id, newKey). Edge endpoints are resolved via the checkpoint's keymap when
// checkpointDir is non-empty, falling back to a point read of the source plus
// KeySpec.Derive — the same fallback migrate copy itself uses for an endpoint it did
// not see during its vertices phase.
func sampleCheck(ctx context.Context, srcSQ, dstSQ *cosmosql.Client, opt migrate.TransformOptions, checkpointDir string, n int, report *migrate.CheckReport) error {
	var km *migrate.KeyMap
	if checkpointDir != "" {
		if k, err := migrate.OpenKeyMap(checkpointDir); err == nil {
			km = k
			defer km.Close()
		}
	}

	res, err := srcSQ.Query(ctx, fmt.Sprintf("SELECT TOP %d * FROM c", n), n)
	if err != nil {
		return err
	}
	report.Sampled = len(res.Rows)

	resolve := func(id, oldPK string) (string, error) {
		if km != nil {
			if k, ok := km.Get(id); ok {
				return k, nil
			}
		}
		raw, _, err := srcSQ.ReadDoc(ctx, id, oldPK)
		if err != nil {
			return "", err
		}
		var d graphmodel.Doc
		if err := json.Unmarshal(raw, &d); err != nil {
			return "", err
		}
		return opt.Key.Derive(&d)
	}

	for _, row := range res.Rows {
		var d graphmodel.Doc
		if err := json.Unmarshal(row, &d); err != nil {
			return err
		}

		var (
			transformed []byte
			newKey      string
		)
		if d.Edge() {
			oldSrcPK, _, _ := d.Prop(opt.SourcePKProp)
			srcKey, err := resolve(d.VertexID, oldSrcPK)
			if err != nil {
				continue // endpoint unresolvable; covered by the count/dangling comparison above
			}
			oldSinkPK, _ := d.SinkPartitionValue()
			sinkKey, err := resolve(d.Sink, oldSinkPK)
			if err != nil {
				continue
			}
			out, err := migrate.TransformEdge(&d, srcKey, sinkKey, opt)
			if err != nil {
				return fmt.Errorf("transform edge %s: %w", d.ID, err)
			}
			transformed, newKey = out, srcKey
		} else {
			vout, err := migrate.TransformVertex(&d, opt)
			if err != nil {
				return fmt.Errorf("transform vertex %s: %w", d.ID, err)
			}
			transformed, newKey = vout.Doc, vout.NewKey
		}

		destRaw, _, err := dstSQ.ReadDoc(ctx, d.ID, newKey)
		if err != nil {
			if errors.Is(err, cosmosql.ErrNotFound) {
				report.Missing = append(report.Missing, d.ID)
				continue
			}
			return fmt.Errorf("point read destination %s: %w", d.ID, err)
		}
		eq, detail, err := migrate.CompareAgainstDest(transformed, destRaw)
		if err != nil {
			return fmt.Errorf("compare %s: %w", d.ID, err)
		}
		if !eq {
			report.Mismatched = append(report.Mismatched, fmt.Sprintf("%s: %s", d.ID, detail))
		}
	}
	return nil
}
