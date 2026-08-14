package analyze

import (
	"context"
	"fmt"
	"sort"

	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
)

// TopologyReport is the shape of the graph plus, for each edge label, how much of its
// connectivity crosses a partition boundary.
//
// Cross-partition edges are the mechanism behind expensive traversals on a Gremlin
// container. Every time a traversal follows an edge whose target lives in another
// partition, the backend issues an extra cross-partition read; that is exactly the
// fanoutFactor that shows up in executionProfile(). So this number predicts traversal
// cost before any query is run, and it is the number a re-partitioning has to move.
type TopologyReport struct {
	VertexLabels []LabelStat `json:"vertexLabels"`
	EdgeLabels   []EdgeStat  `json:"edgeLabels"`

	TotalVertices float64 `json:"totalVertices"`
	TotalEdges    float64 `json:"totalEdges"`
	LocalEdges    float64 `json:"localEdges"`
	CrossEdges    float64 `json:"crossEdges"`

	ScanChargeRU float64 `json:"scanChargeRu"`
}

// CrossPartitionRatio is the fraction of all edges that leave their source partition.
func (t *TopologyReport) CrossPartitionRatio() float64 {
	if t.TotalEdges == 0 {
		return 0
	}
	return t.CrossEdges / t.TotalEdges
}

type LabelStat struct {
	Label string  `json:"label"`
	Count float64 `json:"count"`
}

type EdgeStat struct {
	Label      string  `json:"label"`
	Count      float64 `json:"count"`
	Local      float64 `json:"local"`
	Cross      float64 `json:"cross"`
	CrossRatio float64 `json:"crossRatio"`
}

type labelRow struct {
	Label any     `json:"label"`
	Count float64 `json:"n"`
}

// Topology counts vertices and edges per label and measures edge locality against the
// container's current partition key.
//
// All of the work is done server-side with GROUP BY, so the RU cost is a few index
// scans rather than a full document read of the graph.
func Topology(ctx context.Context, sq *cosmosql.Client, facts *cosmosql.ContainerFacts) (*TopologyReport, error) {
	if facts.PartitionKeyProperty == "" {
		return nil, fmt.Errorf("container has no partition key definition to analyse")
	}
	pk := SQLAccessor(facts.PartitionKeyProperty)
	rep := &TopologyReport{}

	run := func(sql string) (map[string]float64, error) {
		rows, ru, err := cosmosql.QueryInto[labelRow](ctx, sq, sql, 0)
		rep.ScanChargeRU += ru
		if err != nil {
			return nil, err
		}
		out := make(map[string]float64, len(rows))
		for _, r := range rows {
			out[keyString(r.Label)] += r.Count
		}
		return out, nil
	}

	vertices, err := run("SELECT c.label AS label, COUNT(1) AS n FROM c WHERE NOT IS_DEFINED(c._isEdge) GROUP BY c.label")
	if err != nil {
		return nil, fmt.Errorf("count vertices by label: %w", err)
	}
	edges, err := run("SELECT c.label AS label, COUNT(1) AS n FROM c WHERE IS_DEFINED(c._isEdge) GROUP BY c.label")
	if err != nil {
		return nil, fmt.Errorf("count edges by label: %w", err)
	}
	// An edge document is stored in its source vertex's partition, so an edge is
	// partition-local exactly when its recorded sink partition equals its own.
	local, err := run(fmt.Sprintf(
		"SELECT c.label AS label, COUNT(1) AS n FROM c WHERE IS_DEFINED(c._isEdge) AND c._sinkPartition = %s GROUP BY c.label", pk))
	if err != nil {
		return nil, fmt.Errorf("count partition-local edges: %w", err)
	}

	for label, n := range vertices {
		rep.VertexLabels = append(rep.VertexLabels, LabelStat{Label: label, Count: n})
		rep.TotalVertices += n
	}
	sort.Slice(rep.VertexLabels, func(i, j int) bool {
		return rep.VertexLabels[i].Count > rep.VertexLabels[j].Count
	})

	for label, n := range edges {
		s := EdgeStat{Label: label, Count: n, Local: local[label]}
		s.Cross = s.Count - s.Local
		if s.Count > 0 {
			s.CrossRatio = s.Cross / s.Count
		}
		rep.EdgeLabels = append(rep.EdgeLabels, s)
		rep.TotalEdges += s.Count
		rep.LocalEdges += s.Local
		rep.CrossEdges += s.Cross
	}
	sort.Slice(rep.EdgeLabels, func(i, j int) bool {
		return rep.EdgeLabels[i].Cross > rep.EdgeLabels[j].Cross
	})
	return rep, nil
}
