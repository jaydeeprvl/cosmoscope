package analyze

import (
	"math"
	"sort"
)

// Distribution summarises how unevenly a quantity is spread across keys. It is used
// for logical partition document counts and for candidate partition key value counts.
type Distribution struct {
	Keys  int     `json:"keys"`
	Total float64 `json:"total"`
	Mean  float64 `json:"mean"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
	Min   float64 `json:"min"`

	// SkewFactor is max/mean. 1.0 is perfectly even. Cosmos spreads logical partitions
	// over physical ones by hash, so a high skew factor means one physical partition
	// absorbs a disproportionate share of both storage and RU/s — the usual cause of
	// 429s on a container that looks under-provisioned in aggregate.
	SkewFactor float64 `json:"skewFactor"`

	// Gini is 0 for a perfectly even spread and approaches 1 as load concentrates.
	Gini float64 `json:"gini"`

	// TopShare is the fraction of the total held by the largest key.
	TopShare float64 `json:"topShare"`
	// Top10Share is the fraction held by the ten largest keys.
	Top10Share float64 `json:"top10Share"`
}

// Evenness maps Gini onto a 0..1 score where 1 is a perfectly balanced key.
func (d Distribution) Evenness() float64 { return 1 - d.Gini }

// Summarize computes distribution statistics from raw per-key counts.
func Summarize(counts []float64) Distribution {
	d := Distribution{Keys: len(counts)}
	if len(counts) == 0 {
		return d
	}
	sorted := append([]float64(nil), counts...)
	sort.Float64s(sorted)

	for _, v := range sorted {
		d.Total += v
	}
	d.Mean = d.Total / float64(len(sorted))
	d.Min = sorted[0]
	d.Max = sorted[len(sorted)-1]
	d.P50 = percentile(sorted, 0.50)
	d.P95 = percentile(sorted, 0.95)
	d.P99 = percentile(sorted, 0.99)
	if d.Mean > 0 {
		d.SkewFactor = d.Max / d.Mean
	}
	d.Gini = gini(sorted)
	if d.Total > 0 {
		d.TopShare = d.Max / d.Total
		var top10 float64
		for i := len(sorted) - 1; i >= 0 && i > len(sorted)-11; i-- {
			top10 += sorted[i]
		}
		d.Top10Share = top10 / d.Total
	}
	return d
}

// percentile expects sorted input and uses nearest-rank.
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// gini expects sorted ascending input.
func gini(sorted []float64) float64 {
	n := float64(len(sorted))
	if n == 0 {
		return 0
	}
	var sum, weighted float64
	for i, v := range sorted {
		sum += v
		weighted += float64(i+1) * v
	}
	if sum == 0 {
		return 0
	}
	return (2*weighted)/(n*sum) - (n+1)/n
}

// quantileOf returns the value at percentile p of an unsorted sample.
func quantileOf(values []float64, p float64) float64 {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	return percentile(sorted, p)
}
