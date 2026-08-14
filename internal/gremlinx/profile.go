package gremlinx

import (
	"errors"
	"fmt"
	"sort"

	gremlingo "github.com/apache/tinkerpop/gremlin-go/v3/driver"
)

// Plan is a parsed Cosmos executionProfile() result.
//
// Cosmos returns a plan shaped like:
//
//	{ "gremlin": "...", "totalTime": 28, "metrics": [
//	    { "name": "GetVertices", "time": 24,
//	      "annotations": {"percentTime": 85.7},
//	      "counts": {"resultCount": 1},
//	      "storeOps": [{"fanoutFactor": 1, "count": 1, "size": 589, "time": 20.5}] },
//	    ... ] }
//
// fanoutFactor is the signal that matters most here: it is the number of physical
// partitions a store operation had to touch. Anything above 1 is a cross-partition
// query, which is what drives both the RU bill and the tail latency.
type Plan struct {
	Gremlin   string  `json:"gremlin"`
	TotalTime float64 `json:"totalTimeMs"`
	Steps     []Step  `json:"steps"`
}

// Step is one operator in the plan.
type Step struct {
	Name        string    `json:"name"`
	TimeMS      float64   `json:"timeMs"`
	PercentTime float64   `json:"percentTime"`
	ResultCount float64   `json:"resultCount"`
	StoreOps    []StoreOp `json:"storeOps"`
}

// StoreOp is a single backend read issued by a step.
type StoreOp struct {
	FanoutFactor float64 `json:"fanoutFactor"`
	Count        float64 `json:"count"`
	Size         float64 `json:"sizeBytes"`
	TimeMS       float64 `json:"timeMs"`
}

// MaxFanout is the widest partition fan-out anywhere in the plan.
func (p *Plan) MaxFanout() float64 {
	var max float64
	for _, s := range p.Steps {
		for _, op := range s.StoreOps {
			if op.FanoutFactor > max {
				max = op.FanoutFactor
			}
		}
	}
	return max
}

// CrossPartition reports whether any step had to reach more than one partition.
func (p *Plan) CrossPartition() bool { return p.MaxFanout() > 1 }

// DocsScanned is the total number of backend items the plan read.
func (p *Plan) DocsScanned() float64 {
	var n float64
	for _, s := range p.Steps {
		for _, op := range s.StoreOps {
			n += op.Count
		}
	}
	return n
}

// BytesScanned is the total payload the backend returned to the Gremlin layer.
func (p *Plan) BytesScanned() float64 {
	var n float64
	for _, s := range p.Steps {
		for _, op := range s.StoreOps {
			n += op.Size
		}
	}
	return n
}

// ResultsReturned is the result count of the final step, i.e. what the caller got.
func (p *Plan) ResultsReturned() float64 {
	if len(p.Steps) == 0 {
		return 0
	}
	return p.Steps[len(p.Steps)-1].ResultCount
}

// Selectivity is returned/scanned. A very low value means the traversal read a large
// amount of data to produce a small answer — the classic sign that either the
// partition key or the index is wrong for this access path.
func (p *Plan) Selectivity() float64 {
	scanned := p.DocsScanned()
	if scanned == 0 {
		return 0
	}
	return p.ResultsReturned() / scanned
}

// FanoutSteps returns the steps that crossed partitions, widest first.
func (p *Plan) FanoutSteps() []Step {
	var out []Step
	for _, s := range p.Steps {
		for _, op := range s.StoreOps {
			if op.FanoutFactor > 1 {
				out = append(out, s)
				break
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return stepFanout(out[i]) > stepFanout(out[j]) })
	return out
}

// SlowestStep returns the step that consumed the most server time.
func (p *Plan) SlowestStep() (Step, bool) {
	if len(p.Steps) == 0 {
		return Step{}, false
	}
	best := p.Steps[0]
	for _, s := range p.Steps[1:] {
		if s.TimeMS > best.TimeMS {
			best = s
		}
	}
	return best, true
}

func stepFanout(s Step) float64 {
	var max float64
	for _, op := range s.StoreOps {
		if op.FanoutFactor > max {
			max = op.FanoutFactor
		}
	}
	return max
}

// Fanout is the widest fan-out within a single step.
func (s Step) Fanout() float64 { return stepFanout(s) }

// parsePlan converts the driver's deserialized profile payload into a Plan.
func parsePlan(results []*gremlingo.Result) (*Plan, error) {
	if len(results) == 0 {
		return nil, errors.New("executionProfile returned no results")
	}
	root := normalize(results[0].Data)

	// Cosmos wraps the plan in a single-element list on some API versions.
	if list, ok := root.([]any); ok {
		if len(list) == 0 {
			return nil, errors.New("executionProfile returned an empty plan")
		}
		root = list[0]
	}
	m, ok := root.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("unexpected profile shape %T", root)
	}

	plan := &Plan{
		Gremlin:   str(m["gremlin"]),
		TotalTime: toFloat(m["totalTime"]),
	}
	metrics, _ := m["metrics"].([]any)
	for _, raw := range metrics {
		sm, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		step := Step{
			Name:   str(sm["name"]),
			TimeMS: toFloat(sm["time"]),
		}
		if ann, ok := sm["annotations"].(map[string]any); ok {
			step.PercentTime = toFloat(ann["percentTime"])
		}
		if counts, ok := sm["counts"].(map[string]any); ok {
			step.ResultCount = toFloat(counts["resultCount"])
		}
		ops, _ := sm["storeOps"].([]any)
		for _, rawOp := range ops {
			om, ok := rawOp.(map[string]any)
			if !ok {
				continue
			}
			step.StoreOps = append(step.StoreOps, StoreOp{
				FanoutFactor: toFloat(om["fanoutFactor"]),
				Count:        toFloat(om["count"]),
				Size:         toFloat(om["size"]),
				TimeMS:       toFloat(om["time"]),
			})
		}
		plan.Steps = append(plan.Steps, step)
	}
	if len(plan.Steps) == 0 {
		return plan, errors.New("execution profile contained no step metrics")
	}
	return plan, nil
}

// normalize recursively rewrites the driver's GraphSON maps (which use interface{}
// keys) into plain map[string]any so the rest of the package can index them by name.
func normalize(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[k] = normalize(val)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			out[fmt.Sprint(k)] = normalize(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = normalize(val)
		}
		return out
	default:
		return v
	}
}

func str(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}
