package migrate

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
)

// serverProps are Cosmos-managed fields that must never follow a document into
// another container; the destination container assigns its own.
var serverProps = map[string]bool{
	"_rid": true, "_self": true, "_etag": true, "_attachments": true, "_ts": true,
}

// TransformOptions tunes how a document is rewritten for the destination container.
type TransformOptions struct {
	Key KeySpec
	// SourcePKProp is the source container's partition key property, e.g. "itemid".
	SourcePKProp string
	// DropOldKey removes SourcePKProp from the output once TargetProp holds the new
	// value. If SourcePKProp equals Key.TargetProp there is nothing to drop — the new
	// value simply overwrites the old one in place.
	DropOldKey bool
	// DropPropSuffixes removes any user property whose name ends with one of these
	// suffixes (e.g. "_lc" shadow properties). System properties are never dropped
	// this way, regardless of their name.
	DropPropSuffixes []string
}

// VertexOut is a transformed vertex document ready to upsert.
type VertexOut struct {
	ID     string
	NewKey string
	Doc    []byte
}

// TransformVertex derives the new partition key for a vertex document and rewrites it
// for the destination container: server properties stripped, configured suffixed
// properties dropped, the new key written flat under Key.TargetProp. Enveloped user
// properties are copied byte-for-byte from d.Raw — they are never touched.
func TransformVertex(d *graphmodel.Doc, opt TransformOptions) (VertexOut, error) {
	newKey, err := opt.Key.Derive(d)
	if err != nil {
		return VertexOut{}, err
	}
	out, err := rewrite(d, newKey, opt)
	if err != nil {
		return VertexOut{}, err
	}
	return VertexOut{ID: d.ID, NewKey: newKey, Doc: out}, nil
}

// TransformEdge rewrites an edge document for the destination container. srcNewKey is
// the derived key of the edge's own (source) partition; sinkNewKey is the derived key
// of its target vertex, written to _sinkPartition. Identity fields
// (id/label/_vertexId/_sink/_sinkLabel/_vertexLabel) pass through untouched.
func TransformEdge(d *graphmodel.Doc, srcNewKey, sinkNewKey string, opt TransformOptions) ([]byte, error) {
	out, err := rewrite(d, srcNewKey, opt)
	if err != nil {
		return nil, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(out, &m); err != nil {
		return nil, fmt.Errorf("document %q: %w", d.ID, err)
	}
	sinkQuoted, err := json.Marshal(sinkNewKey)
	if err != nil {
		return nil, fmt.Errorf("document %q: marshal sink partition: %w", d.ID, err)
	}
	m["_sinkPartition"] = json.RawMessage(sinkQuoted)
	b, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("document %q: marshal transformed edge: %w", d.ID, err)
	}
	return b, nil
}

// rewrite applies the transformations shared by vertices and edges: strip server
// props, drop configured suffixes, drop or overwrite the old key, set the new one.
func rewrite(d *graphmodel.Doc, newKey string, opt TransformOptions) ([]byte, error) {
	out := make(map[string]json.RawMessage, len(d.Raw))
	for k, v := range d.Raw {
		out[k] = v
	}

	for k := range out {
		if serverProps[k] {
			delete(out, k)
		}
	}

	if len(opt.DropPropSuffixes) > 0 {
		for k := range out {
			if graphmodel.IsSystemProp(k) {
				continue
			}
			for _, suf := range opt.DropPropSuffixes {
				if suf != "" && strings.HasSuffix(k, suf) {
					delete(out, k)
					break
				}
			}
		}
	}

	if opt.DropOldKey && opt.SourcePKProp != "" && opt.SourcePKProp != opt.Key.TargetProp {
		delete(out, opt.SourcePKProp)
	}

	quoted, err := json.Marshal(newKey)
	if err != nil {
		return nil, fmt.Errorf("document %q: marshal new key: %w", d.ID, err)
	}
	out[opt.Key.TargetProp] = json.RawMessage(quoted)

	b, err := json.Marshal(out)
	if err != nil {
		return nil, fmt.Errorf("document %q: marshal transformed document: %w", d.ID, err)
	}
	return b, nil
}
