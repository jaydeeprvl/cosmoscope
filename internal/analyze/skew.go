package analyze

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/jaydeeprvl/cosmoscope/internal/cosmosql"
)

// SkewReport describes how the graph is spread over the container's current
// partition key.
type SkewReport struct {
	PartitionKeyPath string       `json:"partitionKeyPath"`
	Docs             Distribution `json:"docDistribution"`
	Edges            Distribution `json:"edgeDistribution"`

	TotalDocs     float64 `json:"totalDocs"`
	TotalEdges    float64 `json:"totalEdges"`
	TotalVertices float64 `json:"totalVertices"`

	// HotPartitions are the largest logical partitions, biggest first.
	HotPartitions []PartitionStat `json:"hotPartitions"`

	// Truncated is set when the container has more logical partitions than the scan
	// limit allowed, meaning the statistics describe only the partitions read.
	Truncated bool `json:"truncated"`

	// EstAvgDocBytes is the mean serialized document size from a sample, used to turn
	// document counts into a storage estimate against Cosmos' 20 GB logical partition
	// ceiling.
	EstAvgDocBytes float64 `json:"estAvgDocBytes"`

	ScanChargeRU float64 `json:"scanChargeRu"`
}

// PartitionStat is one logical partition's occupancy.
type PartitionStat struct {
	Key      string  `json:"key"`
	Docs     float64 `json:"docs"`
	Edges    float64 `json:"edges"`
	Vertices float64 `json:"vertices"`
	// EstBytes projects storage from the sampled mean document size.
	EstBytes float64 `json:"estBytes"`
	Share    float64 `json:"share"`
}

type groupRow struct {
	PK    any     `json:"pk"`
	Count float64 `json:"n"`
}

// Skew aggregates document and edge counts per logical partition key using the SQL
// plane. maxPartitions caps how many groups are read back.
func Skew(ctx context.Context, sq *cosmosql.Client, facts *cosmosql.ContainerFacts, maxPartitions int) (*SkewReport, error) {
	if facts.PartitionKeyProperty == "" {
		return nil, fmt.Errorf("container has no partition key definition to analyse")
	}
	accessor := SQLAccessor(facts.PartitionKeyProperty)

	rep := &SkewReport{PartitionKeyPath: facts.PartitionKeyPaths[0]}

	docSQL := fmt.Sprintf("SELECT %s AS pk, COUNT(1) AS n FROM c GROUP BY %s", accessor, accessor)
	docRows, ru, err := cosmosql.QueryInto[groupRow](ctx, sq, docSQL, maxPartitions)
	rep.ScanChargeRU += ru
	if err != nil {
		return nil, fmt.Errorf("aggregate documents per partition: %w", err)
	}
	rep.Truncated = maxPartitions > 0 && len(docRows) >= maxPartitions

	edgeSQL := fmt.Sprintf(
		"SELECT %s AS pk, COUNT(1) AS n FROM c WHERE IS_DEFINED(c._isEdge) GROUP BY %s", accessor, accessor)
	edgeRows, ru, err := cosmosql.QueryInto[groupRow](ctx, sq, edgeSQL, maxPartitions)
	rep.ScanChargeRU += ru
	if err != nil {
		return nil, fmt.Errorf("aggregate edges per partition: %w", err)
	}

	edgesByKey := make(map[string]float64, len(edgeRows))
	for _, r := range edgeRows {
		edgesByKey[keyString(r.PK)] += r.Count
	}

	stats := make([]PartitionStat, 0, len(docRows))
	docCounts := make([]float64, 0, len(docRows))
	edgeCounts := make([]float64, 0, len(docRows))
	for _, r := range docRows {
		k := keyString(r.PK)
		s := PartitionStat{Key: k, Docs: r.Count, Edges: edgesByKey[k]}
		s.Vertices = s.Docs - s.Edges
		stats = append(stats, s)
		docCounts = append(docCounts, s.Docs)
		edgeCounts = append(edgeCounts, s.Edges)
		rep.TotalDocs += s.Docs
		rep.TotalEdges += s.Edges
	}
	rep.TotalVertices = rep.TotalDocs - rep.TotalEdges
	rep.Docs = Summarize(docCounts)
	rep.Edges = Summarize(edgeCounts)

	sort.Slice(stats, func(i, j int) bool { return stats[i].Docs > stats[j].Docs })
	if len(stats) > 25 {
		stats = stats[:25]
	}
	for i := range stats {
		if rep.TotalDocs > 0 {
			stats[i].Share = stats[i].Docs / rep.TotalDocs
		}
	}
	rep.HotPartitions = stats
	return rep, nil
}

// EstimateDocBytes samples documents and records their mean serialized size, so that
// document counts can be read against the 20 GB logical partition limit.
func (r *SkewReport) EstimateDocBytes(ctx context.Context, sq *cosmosql.Client, sampleSize int) error {
	res, err := sq.Query(ctx, fmt.Sprintf("SELECT TOP %d * FROM c", sampleSize), sampleSize)
	r.ScanChargeRU += res.ChargeRU
	if err != nil {
		return err
	}
	if len(res.Rows) == 0 {
		return nil
	}
	var total float64
	for _, row := range res.Rows {
		total += float64(len(row))
	}
	r.EstAvgDocBytes = total / float64(len(res.Rows))
	for i := range r.HotPartitions {
		r.HotPartitions[i].EstBytes = r.HotPartitions[i].Docs * r.EstAvgDocBytes
	}
	return nil
}

// LogicalPartitionLimitBytes is Cosmos' hard 20 GB ceiling on a single logical
// partition. Exceeding it makes writes to that key fail outright, so it is a
// correctness cliff rather than a cost concern.
const LogicalPartitionLimitBytes = 20 * 1024 * 1024 * 1024

// SQLAccessor builds a bracket-quoted document accessor from a property name,
// so that "tenantId" becomes c["tenantId"] and "meta.tenantId" becomes
// c["meta"]["tenantId"]. Bracket form avoids collisions with SQL keywords.
func SQLAccessor(prop string) string {
	var b strings.Builder
	b.WriteString("c")
	for _, seg := range strings.Split(prop, ".") {
		if seg == "" {
			continue
		}
		fmt.Fprintf(&b, "[%q]", seg)
	}
	return b.String()
}

func keyString(v any) string {
	if v == nil {
		return "<undefined>"
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}
