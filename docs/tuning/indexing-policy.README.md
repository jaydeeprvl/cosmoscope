# Recommended indexing policy — how to apply it

`indexing-policy.recommended.json` replaces the (assumed) default policy, which indexes
every property path on every document. Confirm the current policy is actually
default-everything with `cosmoscope doctor` before applying this — if it's already an
include-list, diff against this file instead of overwriting it.

## Why each system path must stay indexed

The Gremlin API is a translation layer over the SQL API: every Gremlin step compiles to
a SQL query against these fields, so excluding them breaks traversals rather than just
slowing them down.

- `/itemid/?` — the partition key property. Needed for the point-read/partition-routing
  path independent of indexing, but Gremlin's own `has('itemid', ...)` filters still
  query it.
- `/label/?` — every `hasLabel()` / vertex-label match compiles to a filter on this.
- `/_isEdge/?` — how the engine distinguishes vertex docs from edge docs in the
  underlying container; `V()` vs `E()` depends on it.
- `/_sink/?`, `/_vertexId/?`, `/_sinkPartition/?` — edge traversal internals: source/target
  vertex id and the target's partition key. `out()`/`in()`/`both()` and any cross-partition
  edge lookup use these to find the other side of the edge.

Dropping any of the above doesn't make queries cheaper — it makes them fail or silently
fall back to full scans, which is worse than the current default policy.

## Finding the real queried properties

The three `/<queried-prop-guid-N>/?` entries are placeholders. The real list is: every
property GUID referenced in a `has(...)` or `values(...)` step anywhere in production
Gremlin traffic — not every property that exists on a vertex (avg 25 props/vertex, max
62 — indexing them all is exactly the cost problem this policy fixes).

1. Fill in `workloads/prod.yaml` with real query shapes and property GUIDs (see the
   header comment in that file for the Log Analytics query to source call volumes).
2. Union the property GUIDs used in `has()`/`values()` across every entry in that file.
3. Also grep any request-path Gremlin string construction in application code — the
   workload file is a sample, not a guarantee of completeness — and add anything the
   workload missed.
4. Replace the three placeholder `includedPaths` entries with that full list, one entry
   per property GUID, using the same `"/<guid>/?"` form.

Do not include the 177,607 `*_lc` shadow properties in this list — see
`query-hygiene.md` for why they should be eliminated rather than indexed.

## Expected effect

Vertices average 25 properties (max 62) at ~3KB average size (p95 3.2KB, max 14.4KB).
Indexing all of them means every write pays index-maintenance RU for ~25 property paths
it will never be queried on. Moving from index-everything to an include-list of system
paths + actually-queried properties typically drops write RU 3-10x on documents this
wide. Edges are 60% of total stored bytes (257MB vs 169MB vertices) and carry their own
properties flatly (not enveloped) — the same include-list discipline applies to any
edge-only properties that get queried.

Read RU for the *queries in this workload* is largely unaffected by this change — it's
driven by partition fan-out (see `query-hygiene.md` and the edge-locality numbers), not
by indexing. This policy is a write-cost and storage-cost fix, not a fan-out fix.

## Rollout procedure

Indexing policy changes are applied online — the container stays readable/writable
during the change — but Cosmos runs a background **index transformation** (reindex) that
consumes RU against the container's own throughput budget while it runs.

1. Apply during an off-peak window; the reindex competes with production traffic for RU
   on the same container.
2. If on manual (non-autoscale) throughput, consider a temporary throughput bump for the
   duration of the reindex.
3. Monitor progress via the index transformation progress reported on the container
   (visible through the Azure SDK response headers / Data Explorer "Indexing Policy" tab
   as percent complete). Do not assume it's instant — time scales with document count and
   average document size, and this container has ~219K documents at up to 14.4KB each.
4. Until the transformation reaches 100%, some documents are served by the old policy and
   some by the new one; do not draw RU-cost conclusions by comparing `cosmoscope profile`
   runs taken mid-transformation.

## Warning: unindexed property filters become full scans

Any query that filters (`has()`, range, etc.) on a property NOT in `includedPaths` no
longer uses the index for that predicate — Cosmos falls back to scanning every candidate
document and evaluating the filter in memory. Combined with an unanchored query (no
`itemid` predicate), this is the worst case: a full cross-partition scan with no index
assist. Before applying this policy, re-run the full `workloads/prod.yaml` set through
`cosmoscope profile` against a policy that includes every property actually filtered on
in production — missing even one property here can turn a cheap query into the most
expensive one in the workload.
