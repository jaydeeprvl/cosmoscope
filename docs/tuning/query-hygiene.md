# Query hygiene checklist — Cosmos DB Gremlin

Practical rules for the engineering team, grounded in this tenant's measured export
(219,471 docs; 64.1% of edges cross-partition; 127 logical partitions, largest holding
~20% of all docs; PermissionSet supernodes up to 30,574 edges; 177,607 `*_lc` shadow
properties). Use alongside `workloads/prod.yaml` and
`docs/tuning/indexing-policy.recommended.json`.

## 1. Anchor every traversal

`has('itemid', <pk>)` must be the **first step** of every traversal that runs in a
request path. No exceptions for "it's probably fast":

```groovy
// Good — anchored, single-partition point read
g.V().has('itemid', '<tenantId>|<scanId>|<categoryId>|<nodeId>').out('<edgeLabel>')

// Bad — unanchored, fans out to every physical partition
g.V().hasLabel('<vertexLabel>').has('<propId>', '<propValue>')
```

**Never issue unanchored `g.V()` in a request path.** With 127 logical partitions today
(and growing — the container is expected to reach 1.3TB/client scale), an unanchored
scan's cost scales with partition count, not with what the caller needed. The
`unanchored-property-scan` entry in `workloads/prod.yaml` exists specifically to measure
this cost — if it shows nonzero `callsPerDay` from Log Analytics, treat that call site as
a P0 fix regardless of anything else in this document.

Anchoring works even when the caller only knows part of the composite key: prefer
filtering by the composite `itemid` you *do* know over `hasLabel()+has()` alone, even if
that means restructuring the call to compute the composite key first.

## 2. Reading `executionProfile()` output

`cosmoscope profile` appends `.executionProfile()` automatically. When reading its
output (or a raw Gremlin trace), look at:

- **fanoutFactor** — number of physical partitions touched. 1 is a point read. Anything
  above 1 on a query anchored to a single `itemid` means the edges being traversed cross
  partitions (expected on the 93%/97%-cross edge labels measured in this export) —
  cross-check against the specific edge label before assuming the query itself is wrong.
- **documents read vs. documents returned (selectivity)** — a query reading thousands of
  documents to return tens is a selectivity problem, usually meaning: missing/insufficient
  filtering before a fan-out step, or an unindexed predicate forcing a scan-and-filter (see
  `indexing-policy.README.md`'s "unindexed property filters become full scans" warning).
- Compare the RU of a candidate query against the `tenant-anchored-vertex-lookup` control
  shape in `workloads/prod.yaml` — that's the floor. Anything an order of magnitude above
  it needs a reason (multi-hop, supernode, or a real bug).

## 3. Supernode mitigation

PermissionSet-class vertices are measured up to 30,574 edges; several others exceed
10,000. Unbounded expansion off these vertices reads and bills for every edge document
whether or not the caller needed all of them.

- **`limit()` before materializing.** Compare `permissionset-supernode-expansion-unbounded`
  vs. `-limited` in `workloads/prod.yaml` via `cosmoscope profile` to get the concrete RU
  delta for your data before rolling this out broadly.
- **Filter by edge label before traversing**, not after: `out('<specificEdgeLabel>')`
  rather than `out()` followed by a label filter — the latter still reads every edge off
  the vertex to check its label.
- **Bucketed intermediate vertices** for genuinely high-fan-out relationships (e.g., a
  PermissionSet with 30K grants): introduce an intermediate "bucket" vertex layer so no
  single vertex carries more than a few hundred to a few thousand edges, and traversals
  page through buckets instead of one supernode. This is a schema change — treat it as a
  longer-term remediation item, not a quick fix, and validate the access patterns in
  `workloads/prod.yaml` still work against the bucketed shape before migrating.

## 4. The `_lc` shadow-property problem

177,607 duplicated `*_lc` lowercase shadow properties exist on vertices (avg 3.2 per
vertex) purely to work around case-insensitive search. This roughly doubles the indexed,
written, and stored footprint for every property that has a case-insensitive search
requirement, on top of the general index-everything cost covered in
`indexing-policy.README.md`.

**Alternative:** store the canonicalized (lowercase) value **once**, in the property that
is actually queried and indexed, and keep the original display-casing value in a
**second, non-indexed** property used only for rendering:

```
<propId>        = "acme corp"        # canonical, lowercase, indexed, queried via has()
<propId>_display = "Acme Corp"       # original casing, excluded from indexingPolicy,
                                      # read via valueMap() for UI display only
```

This eliminates the `*_lc` duplication pattern (query the canonical property directly
instead of a shadow copy) while still preserving original casing for display, and the
display property costs nothing in index-maintenance RU because it's excluded from
`includedPaths`.

## 5. Throughput checks

- **Autoscale vs. manual**: if traffic is bursty (DSPM scans are inherently batchy —
  large write bursts during a scan, read-heavy in between), autoscale absorbs bursts
  without manual RU planning; manual throughput requires provisioning for peak, wasting
  RU at idle. Check which mode is active and whether it matches the traffic shape.
- **429 rate**: check `TotalRequestUnits`/`ThrottledRequests`-style metrics (or 429s
  surfaced through the SDK) in Azure Monitor. A nonzero, non-trivial 429 rate under
  provisioned (not autoscale-capped) throughput is a capacity signal; a 429 rate that
  spikes specifically during scan writes points at write-path RU (indexing policy, see
  above) rather than raw capacity.
- **Per-container vs. shared database throughput**: if this container shares database-
  level throughput with other containers, a noisy-neighbor container can starve it
  independent of anything measured here. Confirm which model is in use before attributing
  429s solely to this container's query/write patterns.

## 6. Billing triage — symptom to cause

| Symptom | Likely cause | Where to look |
|---|---|---|
| Write RU spikes / high RU per upsert | Index-everything policy on ~25-prop (up to 62) vertices; `*_lc` duplication doubling written properties | `indexing-policy.recommended.json`, section 4 above |
| Read RU spikes / high RU per query | Cross-partition fan-out (64.1% of edges cross-partition; two dominant labels at 93%/97% cross) or unanchored queries hitting all 127 partitions | `workloads/prod.yaml` fanoutFactor per query, section 1-2 above |
| Storage growth outpacing document count | `*_lc` shadow-property duplication (177,607 extra properties); edge property bloat (edges are 60% of total bytes at 257MB vs. 169MB vertices) | Section 4 above; audit edge property width per label |
| One query disproportionately expensive vs. its siblings | Supernode expansion without `limit()`/label filtering | Section 3 above; compare against the `-limited` workload variant |
| RU cost that won't go down no matter what's fixed above | Partition key itself: itemid depth is inconsistent (1-4 segments; depth3=51,532 docs, depth4=155,651 docs) and a naive re-key to depth-2 concentrates 94% of data (400MB/457MB) into one logical partition — a 20GB hard-limit risk at scale. This is a partition-key redesign question, out of scope for query/indexing hygiene alone. | Re-key simulation numbers in the tuning brief; treat as a separate workstream |
