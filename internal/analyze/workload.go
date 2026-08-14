package analyze

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/jaydeeprvl/cosmoscope/internal/gremlinx"
)

// Workload is a set of representative traversals to measure. Point it at the queries
// your application actually issues — the analysis is only as good as the sample of
// real access paths it is given.
type Workload struct {
	Name    string  `yaml:"name" json:"name"`
	Queries []Query `yaml:"queries" json:"queries"`
}

type Query struct {
	Name string `yaml:"name" json:"name"`
	// Gremlin is the traversal to run. cosmoscope appends .executionProfile() itself.
	Gremlin string `yaml:"gremlin" json:"gremlin"`
	// Repeat overrides the global iteration count for this query.
	Repeat int `yaml:"repeat" json:"repeat,omitempty"`
	// CallsPerDay lets the report turn per-query RU into a monthly cost estimate.
	CallsPerDay float64 `yaml:"callsPerDay" json:"callsPerDay,omitempty"`
}

// LoadWorkload reads a workload definition from a YAML file.
func LoadWorkload(path string) (*Workload, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read workload: %w", err)
	}
	var w Workload
	if err := yaml.Unmarshal(b, &w); err != nil {
		return nil, fmt.Errorf("parse workload %s: %w", path, err)
	}
	if len(w.Queries) == 0 {
		return nil, fmt.Errorf("workload %s defines no queries", path)
	}
	for i, q := range w.Queries {
		if q.Gremlin == "" {
			return nil, fmt.Errorf("workload %s: query %d has no gremlin traversal", path, i)
		}
	}
	return &w, nil
}

// WorkloadReport is the measured cost of every query in a workload.
type WorkloadReport struct {
	Workload string        `json:"workload"`
	Queries  []QueryReport `json:"queries"`

	TotalRU     float64 `json:"totalRu"`
	MeasuredRU  float64 `json:"measuredRu"`
	Iterations  int     `json:"iterationsPerQuery"`
	FailedCount int     `json:"failedCount"`
}

// QueryReport is one traversal's measured cost and plan shape.
type QueryReport struct {
	Name    string `json:"name"`
	Gremlin string `json:"gremlin"`

	Runs int `json:"runs"`

	RUMean float64 `json:"ruMean"`
	RUP50  float64 `json:"ruP50"`
	RUP95  float64 `json:"ruP95"`
	RUMax  float64 `json:"ruMax"`

	LatencyP50MS float64 `json:"latencyP50Ms"`
	LatencyP95MS float64 `json:"latencyP95Ms"`

	Throttled int `json:"throttled"`

	// Plan is the executionProfile of the final run.
	Plan *gremlinx.Plan `json:"plan,omitempty"`

	MaxFanout       float64 `json:"maxFanout"`
	CrossPartition  bool    `json:"crossPartition"`
	DocsScanned     float64 `json:"docsScanned"`
	ResultsReturned float64 `json:"resultsReturned"`
	Selectivity     float64 `json:"selectivity"`

	CallsPerDay float64 `json:"callsPerDay,omitempty"`
	// RUPerDay projects the measured mean charge over the stated call volume.
	RUPerDay float64 `json:"ruPerDay,omitempty"`

	Error string `json:"error,omitempty"`
}

// RunWorkload executes every query `iterations` times plus a warm-up run whose cost is
// discarded, since the first execution of a traversal pays one-off plan and connection
// costs that would otherwise distort the mean.
func RunWorkload(gc *gremlinx.Client, w *Workload, iterations int) *WorkloadReport {
	if iterations < 1 {
		iterations = 1
	}
	rep := &WorkloadReport{Workload: w.Name, Iterations: iterations}

	for _, q := range w.Queries {
		runs := iterations
		if q.Repeat > 0 {
			runs = q.Repeat
		}
		qr := QueryReport{Name: q.Name, Gremlin: q.Gremlin, CallsPerDay: q.CallsPerDay}

		// Warm-up; its charge is recorded in the total but not in the statistics.
		if warm, err := gc.Submit(q.Gremlin); err == nil {
			rep.TotalRU += warm.Charge.TotalRU
		}

		var rus, latencies []float64
		var lastPlan *gremlinx.Plan
		for i := 0; i < runs; i++ {
			resp, plan, err := gc.Profile(q.Gremlin)
			if resp != nil {
				rep.TotalRU += resp.Charge.TotalRU
				rus = append(rus, resp.Charge.TotalRU)
				latencies = append(latencies, float64(resp.Wall)/float64(time.Millisecond))
				if resp.Charge.Throttled() {
					qr.Throttled++
				}
			}
			if err != nil {
				if qr.Error == "" {
					qr.Error = err.Error()
				}
				continue
			}
			lastPlan = plan
		}

		qr.Runs = len(rus)
		if len(rus) > 0 {
			var sum float64
			for _, v := range rus {
				sum += v
				if v > qr.RUMax {
					qr.RUMax = v
				}
			}
			qr.RUMean = sum / float64(len(rus))
			qr.RUP50 = quantileOf(rus, 0.50)
			qr.RUP95 = quantileOf(rus, 0.95)
			rep.MeasuredRU += sum
		}
		if len(latencies) > 0 {
			qr.LatencyP50MS = quantileOf(latencies, 0.50)
			qr.LatencyP95MS = quantileOf(latencies, 0.95)
		}
		if lastPlan != nil {
			qr.Plan = lastPlan
			qr.MaxFanout = lastPlan.MaxFanout()
			qr.CrossPartition = lastPlan.CrossPartition()
			qr.DocsScanned = lastPlan.DocsScanned()
			qr.ResultsReturned = lastPlan.ResultsReturned()
			qr.Selectivity = lastPlan.Selectivity()
		}
		if qr.Error != "" {
			rep.FailedCount++
		}
		if q.CallsPerDay > 0 {
			qr.RUPerDay = qr.RUMean * q.CallsPerDay
		}
		rep.Queries = append(rep.Queries, qr)
	}
	return rep
}

// ProjectedRUPerSecond is the steady-state RU/s the workload implies, which is what a
// container has to be provisioned for.
func (r *WorkloadReport) ProjectedRUPerSecond() float64 {
	var perDay float64
	for _, q := range r.Queries {
		perDay += q.RUPerDay
	}
	return perDay / 86400
}
