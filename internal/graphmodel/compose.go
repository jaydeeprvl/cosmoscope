package graphmodel

import "strings"

// CompositeKeyValue is the shared derived-key contract between candidate scoring
// (internal/analyze) and migration re-keying: given the component property names of a
// candidate composite key (e.g. ["tenantId", "region"]) and a document's resolved
// property values, it returns the same "|"-joined string both call sites must produce
// for the same document. ok is false if any component is missing from vals, since a
// partial key is not a valid partition key value.
//
// There must be exactly one implementation of this join. If scoring and migration ever
// compute it differently, the EdgeLocality numbers measured during analysis stop
// describing the data migration actually produces.
func CompositeKeyValue(components []string, vals map[string]string) (string, bool) {
	out := make([]string, 0, len(components))
	for _, c := range components {
		v, ok := vals[c]
		if !ok {
			return "", false
		}
		out = append(out, v)
	}
	return strings.Join(out, "|"), true
}
