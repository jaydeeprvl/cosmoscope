package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/jaydeeprvl/cosmoscope/internal/analyze"
	"github.com/jaydeeprvl/cosmoscope/internal/verify"
)

// runVerify compares two previously captured analysis bundles — a before-migration
// baseline and an after-migration re-run against the same workload — entirely offline.
// It does not call bindCommon: there is nothing to connect to here, only two JSON files
// on disk, so the connection flags every other command carries would be dead weight.
func runVerify(ctx context.Context, args []string) error {
	_ = ctx // no network access; kept for signature symmetry with the other run<Name> commands

	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	beforePath := fs.String("before", "", "path to the baseline analysis bundle JSON, e.g. from `analyze -json -out` (required)")
	afterPath := fs.String("after", "", "path to the after-migration analysis bundle JSON (required)")
	jsonOut := fs.Bool("json", false, "emit JSON instead of a text report")
	outPath := fs.String("out", "", "write the report to a file instead of stdout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *beforePath == "" || *afterPath == "" {
		return errors.New("verify requires -before <bundle.json> and -after <bundle.json>")
	}

	before, err := loadBundle(*beforePath)
	if err != nil {
		return fmt.Errorf("load -before: %w", err)
	}
	after, err := loadBundle(*afterPath)
	if err != nil {
		return fmt.Errorf("load -after: %w", err)
	}

	cmp := verify.Compare(before, after)
	cmp.BeforeFile = *beforePath
	cmp.AfterFile = *afterPath

	w := os.Stdout
	if *outPath != "" {
		f, err := os.Create(*outPath)
		if err != nil {
			return fmt.Errorf("create %s: %w", *outPath, err)
		}
		defer f.Close()
		w = f
	}
	if *jsonOut {
		return cmp.JSON(w)
	}
	cmp.Text(w)
	if *outPath != "" {
		fmt.Fprintf(os.Stderr, "report written to %s\n", *outPath)
	}
	return nil
}

// loadBundle decodes a bundle previously written by report.JSON. This round trip is
// what analyze.Severity's UnmarshalJSON exists for.
func loadBundle(path string) (*analyze.Bundle, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var bundle analyze.Bundle
	if err := json.Unmarshal(b, &bundle); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	return &bundle, nil
}
