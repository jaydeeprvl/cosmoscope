// Package graphmodel decodes the document layout Cosmos uses to store a Gremlin graph.
//
// Cosmos does not store a graph natively. It stores documents, and the Gremlin layer
// projects them. Knowing the layout is what lets cosmoscope reason about partitioning
// without guessing:
//
//	vertex: {"id":"1","label":"person","tenantId":"acme",
//	         "name":[{"id":"...","_value":"marko"}]}
//
//	edge:   {"id":"e1","label":"knows","_isEdge":true,
//	         "_vertexId":"1","_vertexLabel":"person","tenantId":"acme",
//	         "_sink":"2","_sinkLabel":"person","_sinkPartition":"globex"}
//
// The edge layout is the useful part. An edge document lives in its *source* vertex's
// partition and records the target's partition in _sinkPartition. So a single scan of
// edge documents tells us exactly how much of the graph's connectivity crosses a
// partition boundary — which is what forces traversals to fan out.
package graphmodel

import (
	"encoding/json"
	"strings"
)

// System properties Cosmos writes into every document. They are never candidate
// partition keys and should not be treated as user data.
var systemProps = map[string]bool{
	"id": true, "label": true, "_isEdge": true, "_vertexId": true,
	"_vertexLabel": true, "_sink": true, "_sinkLabel": true, "_sinkPartition": true,
	"_rid": true, "_self": true, "_etag": true, "_attachments": true, "_ts": true,
}

// IsSystemProp reports whether a property name is Cosmos/Gremlin plumbing.
func IsSystemProp(name string) bool {
	return systemProps[name] || strings.HasPrefix(name, "_")
}

// Doc is a raw graph document with its user properties left undecoded.
type Doc struct {
	ID            string          `json:"id"`
	Label         string          `json:"label"`
	IsEdge        *bool           `json:"_isEdge"`
	VertexID      string          `json:"_vertexId"`
	VertexLabel   string          `json:"_vertexLabel"`
	Sink          string          `json:"_sink"`
	SinkLabel     string          `json:"_sinkLabel"`
	SinkPartition json.RawMessage `json:"_sinkPartition"`

	// Raw retains every field so user properties can be pulled out by name.
	Raw map[string]json.RawMessage `json:"-"`
}

func (d *Doc) UnmarshalJSON(b []byte) error {
	type alias Doc
	var a alias
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}
	*d = Doc(a)
	return json.Unmarshal(b, &d.Raw)
}

// Edge reports whether this document is an edge rather than a vertex.
func (d *Doc) Edge() bool { return d.IsEdge != nil && *d.IsEdge }

// Prop returns a user property's scalar value as a string, transparently unwrapping
// the [{"id":..,"_value":..}] envelope Gremlin uses for vertex properties.
//
// Multi-valued properties return their first value; ok is true and multi is true.
func (d *Doc) Prop(name string) (value string, multi bool, ok bool) {
	raw, present := d.Raw[name]
	if !present || len(raw) == 0 || string(raw) == "null" {
		return "", false, false
	}

	// Vertex properties: an array of {id, _value} envelopes.
	var envelopes []struct {
		Value json.RawMessage `json:"_value"`
	}
	if err := json.Unmarshal(raw, &envelopes); err == nil && len(envelopes) > 0 {
		if len(envelopes[0].Value) == 0 {
			return "", len(envelopes) > 1, false
		}
		return scalarString(envelopes[0].Value), len(envelopes) > 1, true
	}

	// Partition key and edge properties are stored flat.
	return scalarString(raw), false, true
}

// PropNames lists the user-defined property names on the document.
func (d *Doc) PropNames() []string {
	names := make([]string, 0, len(d.Raw))
	for name := range d.Raw {
		if IsSystemProp(name) {
			continue
		}
		names = append(names, name)
	}
	return names
}

// SinkPartitionValue is the partition key of the edge's target vertex.
func (d *Doc) SinkPartitionValue() (string, bool) {
	if len(d.SinkPartition) == 0 || string(d.SinkPartition) == "null" {
		return "", false
	}
	return scalarString(d.SinkPartition), true
}

// scalarString renders a JSON scalar as a comparable string, stripping quotes from
// strings so that "acme" and acme compare equal across the two storage layouts.
func scalarString(raw json.RawMessage) string {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	return strings.TrimSpace(string(raw))
}
