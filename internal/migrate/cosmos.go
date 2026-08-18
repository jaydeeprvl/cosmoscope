package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
)

// This file is the only place in internal/migrate that couples to a real Cosmos
// account. Everything else in the package depends only on the Source/Dest interfaces
// and stdlib, so it can be exercised entirely with fakes. cosmosql is itself the only
// package that imports azcosmos; the translation from an HTTP status code to a
// cosmosql-level sentinel (cosmosql.ErrNotFound, *cosmosql.ThrottledError) happens
// there. What lives here is strictly interface-shaping: cosmosql's sentinels become
// migrate's (ErrNotFound, *ThrottledError), and raw JSON becomes *graphmodel.Doc.

// cosmosSource adapts a cosmosql.Client to migrate.Source.
type cosmosSource struct {
	c *cosmosql.Client
}

// NewCosmosSource adapts a cosmosql.Client into a migrate.Source.
func NewCosmosSource(c *cosmosql.Client) Source {
	return &cosmosSource{c: c}
}

func (s *cosmosSource) QueryPage(ctx context.Context, sql string, cont *string, pageSize int32) (Page, error) {
	rows, next, ru, err := s.c.QueryPage(ctx, sql, cont, pageSize)
	if err != nil {
		return Page{}, translateErr(err)
	}
	docs := make([]*graphmodel.Doc, len(rows))
	for i, row := range rows {
		var d graphmodel.Doc
		if err := json.Unmarshal(row, &d); err != nil {
			return Page{}, fmt.Errorf("decode document %d of page: %w", i, err)
		}
		docs[i] = &d
	}
	return Page{Docs: docs, Continuation: next, ChargeRU: ru}, nil
}

func (s *cosmosSource) ReadDoc(ctx context.Context, id, pk string) (*graphmodel.Doc, float64, error) {
	raw, ru, err := s.c.ReadDoc(ctx, id, pk)
	if err != nil {
		return nil, ru, translateErr(err)
	}
	var d graphmodel.Doc
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, ru, fmt.Errorf("decode document %q: %w", id, err)
	}
	return &d, ru, nil
}

// cosmosDest adapts a cosmosql.Client to migrate.Dest.
type cosmosDest struct {
	c *cosmosql.Client
}

// NewCosmosDest adapts a cosmosql.Client into a migrate.Dest.
func NewCosmosDest(c *cosmosql.Client) Dest {
	return &cosmosDest{c: c}
}

func (d *cosmosDest) Upsert(ctx context.Context, pk string, doc []byte) (float64, error) {
	ru, err := d.c.Upsert(ctx, pk, doc)
	if err != nil {
		return ru, translateErr(err)
	}
	return ru, nil
}

// translateErr maps a cosmosql-level sentinel error to the migrate-level equivalent
// (ErrNotFound, *ThrottledError) that Copier's retry and dangling-edge logic knows how
// to recognize. Any other error passes through unchanged.
func translateErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, cosmosql.ErrNotFound) {
		return ErrNotFound
	}
	var te *cosmosql.ThrottledError
	if errors.As(err, &te) {
		return &ThrottledError{RetryAfter: te.RetryAfter}
	}
	return err
}
