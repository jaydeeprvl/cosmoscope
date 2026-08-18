// Package migrate implements the pure, network-free half of a Cosmos-to-Cosmos
// migration: deriving new partition key values, transforming vertex and edge
// documents to carry them, checkpointing progress so a run can crash and resume, and
// driving a source/destination pair through a paged, rate-limited copy.
//
// Nothing in this package talks to Cosmos directly — it depends only on
// internal/graphmodel and the stdlib, so it can be exercised entirely with fakes. The
// azcosmos-specific adapters that implement Source and Dest for a real account live
// elsewhere.
package migrate

import (
	"fmt"
	"strings"

	"github.com/jaydeeprvl/cosmoscope/internal/graphmodel"
)

// KeySpec describes a destination partition key: the existing document properties
// that compose it, in order, and the property name the derived value is written to.
//
// A single-property key ("tenantId") has one component. A composite key
// ("tenantId+scanId") has several, and its value is what
// graphmodel.CompositeKeyValue produces for those components — the same join
// candidate scoring uses, so a migration re-keys documents exactly the way the
// analysis that recommended the key measured it.
type KeySpec struct {
	Components []string
	TargetProp string
}

// ParseKeySpec parses a spec string like "tenantId+scanId" into its components and
// pairs it with the destination property name the derived value will be written to.
func ParseKeySpec(spec, targetProp string) (KeySpec, error) {
	if strings.TrimSpace(spec) == "" {
		return KeySpec{}, fmt.Errorf("key spec is empty")
	}
	if strings.TrimSpace(targetProp) == "" {
		return KeySpec{}, fmt.Errorf("target property is empty")
	}
	parts := strings.Split(spec, "+")
	components := make([]string, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			return KeySpec{}, fmt.Errorf("key spec %q has an empty component", spec)
		}
		components = append(components, p)
	}
	return KeySpec{Components: components, TargetProp: targetProp}, nil
}

// String renders the spec back as "a+b->target", the form stored in a Checkpoint so a
// resume can detect that the key definition changed.
func (k KeySpec) String() string {
	return strings.Join(k.Components, "+") + "->" + k.TargetProp
}

// KeySpecFromString parses the "a+b->target" form KeySpec.String produces (and
// Checkpoint.KeySpec stores) back into a KeySpec. This lets a command like
// `migrate check` reconstruct the key definition a checkpointed copy run used, without
// requiring the operator to repeat -key/-key-prop by hand.
func KeySpecFromString(s string) (KeySpec, error) {
	spec, target, ok := strings.Cut(s, "->")
	if !ok {
		return KeySpec{}, fmt.Errorf("key spec %q is not in the \"components->target\" form", s)
	}
	return ParseKeySpec(spec, target)
}

// Derive computes the new partition key value for a document. It resolves each
// component via Doc.Prop — the same envelope-unwrapping, first-value-of-multi
// stringification candidate scoring uses — then joins them with
// graphmodel.CompositeKeyValue, the single shared implementation of the derived-key
// contract. Errors name the document id so a bad batch can be traced back to source.
func (k KeySpec) Derive(d *graphmodel.Doc) (string, error) {
	vals := make(map[string]string, len(k.Components))
	for _, c := range k.Components {
		v, multi, ok := d.Prop(c)
		if !ok {
			return "", fmt.Errorf("document %q: missing key component %q", d.ID, c)
		}
		if multi {
			return "", fmt.Errorf("document %q: key component %q is multi-valued", d.ID, c)
		}
		vals[c] = v
	}
	v, ok := graphmodel.CompositeKeyValue(k.Components, vals)
	if !ok {
		return "", fmt.Errorf("document %q: could not derive key %q", d.ID, k.String())
	}
	return v, nil
}
