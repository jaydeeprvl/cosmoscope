# cosmoscope

Partition and query-cost analysis for Azure Cosmos DB. Built to answer one question with
measurements instead of intuition:

> If we re-partitioned this container, how much RU — and how much money — would we get back?

This is a proof of concept. Phase one is **analysis only**: it reads, it never writes. The
migration copier is deliberately not built yet, because choosing the target partition key
is the decision worth getting right, and it needs evidence first.

Current target is the **Gremlin** database. The NoSQL database is the next adapter; the
analysis layer is already independent of the query API.

---

## Why a Gremlin container needs its own tool

Cosmos does not store a graph. It stores documents and projects a graph over them:

```jsonc
// vertex — user properties wrapped in an envelope, partition key stored flat
{"id": "user-1", "label": "user", "tenantId": "acme",
 "email": [{"id": "p1", "_value": "marko@acme.test"}]}

// edge — lives in the SOURCE vertex's partition, records the TARGET's partition
{"id": "e-1", "label": "member_of", "_isEdge": true,
 "_vertexId": "user-1", "tenantId": "acme",
 "_sink": "group-9", "_sinkPartition": "globex"}
```

That last field is the whole game. `_sinkPartition != tenantId` means the edge crosses a
partition boundary, and **every traversal that follows it forces an extra cross-partition
read**. Fan-out is not a property of your queries; it is a property of how your graph is
laid out. Counting cross-partition edges predicts traversal cost before running a single
traversal.

So cosmoscope uses both planes of the same account at once:

| Plane | Endpoint | What it is used for |
|---|---|---|
| Gremlin | `wss://<acct>.gremlin.cosmos.azure.com:443/` | Run traversals, capture RU from response headers, capture `executionProfile()` |
| SQL | `https://<acct>.documents.azure.com:443/` | Aggregate the same graph as documents: partition distribution, edge locality, candidate keys |

Aggregations run server-side with `GROUP BY`, so the scans cost a few RU rather than a
full read of the graph.

---

## Install and configure

Requires Go 1.24+.

```bash
go build -o bin/cosmoscope ./cmd/cosmoscope
```

```bash
export COSMOS_ACCOUNT=my-graph-account     # not the full URL, just the name
export COSMOS_KEY=...                      # primary or secondary key
export COSMOS_DATABASE=graphdb
export COSMOS_GRAPH=identity               # the graph/container id
```

Every setting also has a flag (`-account`, `-key`, `-database`, `-graph`). Start with:

```bash
./bin/cosmoscope doctor
```

which proves both planes are reachable and prints the container's partition key and
throughput. If the Gremlin plane connects but the SQL plane does not, check that the
account's document endpoint is not blocked by a firewall rule — they are separate
endpoints on the same account and are often allow-listed separately.

---

## Commands

```
cosmoscope doctor                       verify both planes, print container facts
cosmoscope skew                         document spread across the current key
cosmoscope topology                     graph shape and cross-partition edge ratio
cosmoscope profile -w workload.yaml     measure RU and fan-out per query
cosmoscope candidates                   rank alternative partition keys
cosmoscope analyze -w workload.yaml     everything, plus findings and a projection
```

Add `-json` to any command for the machine-readable bundle, and `-out report.json` to
write it to a file. The JSON is stable enough to diff between runs, which is how you show
a migration actually worked.

### The one to start with

```bash
./bin/cosmoscope analyze -w workloads/example.yaml -n 5 -out baseline.json -json
```

---

## What each analysis measures

**`skew`** — groups every document by its partition key value. Reports document counts per
logical partition, the skew factor (max ÷ mean), a Gini coefficient, and the share held by
the largest partition. It also samples document sizes to estimate each partition against
Cosmos' hard **20 GB per logical partition** limit — that one is a cliff, not a cost
problem: writes to a key start failing outright when it is reached.

**`topology`** — counts vertices and edges per label, then counts how many edges have
`_sinkPartition` different from their own partition. Broken down per edge label, because
the fix usually targets one or two relationship types rather than the whole graph.

**`profile`** — runs each traversal in your workload file `n` times (after a discarded
warm-up), capturing `x-ms-total-request-charge` per run and the `executionProfile()` plan.
Reports RU mean/p95, per-step timing, `fanoutFactor` per step, and selectivity — documents
read versus results returned. A query reading 9,000 documents to return 50 is paying for
8,950 it throws away.

**`candidates`** — samples vertices and edges, discovers every property that could serve as
a partition key, and scores each on:

| Signal | Why it matters | Weight |
|---|---|---|
| Edge locality | Share of edges that would stop crossing partitions | 0.45 |
| Evenness (1 − Gini) | Stops one physical partition absorbing the traffic | 0.25 |
| Coverage | A key missing on some documents is not a key | 0.15 |
| Cardinality | Must comfortably exceed the physical partition count | 0.15 |

Hard disqualifiers are applied on top and reported with reasons: coverage below 95%, fewer
than 100 distinct values, any single value holding more than 10% of the graph, or a
multi-valued property. All thresholds are flags.

It also scores **derived** composite keys (`tenantId+region`), which do not exist on the
documents today and would have to be written during migration. Gremlin containers do not
support hierarchical partition keys, so a concatenated property is the realistic way to get
a two-part key.

**`analyze`** — runs all of the above, applies the rule set, and emits ranked findings plus
a migration projection.

---

## The workload file

Everything RU- and cost-related depends on this file being honest.

```yaml
name: production-p50

queries:
  - name: groups-for-user
    gremlin: "g.V().has('user', 'id', 'user-00001').out('member_of').valueMap()"
    callsPerDay: 900000     # drives the cost projection
```

`callsPerDay` is what turns "210 RU per call" into "$X per month". Get these from
`CDBGremlinRequests` in Log Analytics rather than estimating them. Without them the RU
measurements are still valid, but the cost projection is omitted.

Do not append `.executionProfile()` yourself — cosmoscope adds it.

See `workloads/example.yaml`, which is annotated with why each query shape is included.

---

## Reading the projection

```
Migration projection
Candidate key                  tenantId
Edge locality                  28.0% → 91.0%
Cross-partition edges removed  87.5%
Measured workload cost         1065.5 RU → 261.6 RU projected
RU reduction                   75.4%
Monthly cost                   $12 → $3  (saving $9)
```

The model, stated so it can be argued with: a step fanning out to *F* partitions is assumed
to cost *F* times a single-partition step, so `(F-1)/F` of a query's charge is
fan-out-attributable. Migrating to a key with better edge locality removes that share in
proportion to how much of the remaining cross-partition connectivity the new key
eliminates.

It is an order-of-magnitude estimate that justifies a measurement — not a guarantee. Every
run prints its caveats. In particular it ignores index policy, which can dominate RU on
write-heavy containers, and it assumes your workload file is representative.

---

## Cost of running it

The aggregations are `GROUP BY` scans and the samples are capped, so a run is cheap
relative to what it measures — but it is not free, and every report prints its own RU cost
(`Scan cost: N RU`). On a large container, start with a reduced sample:

```bash
./bin/cosmoscope candidates -vertex-sample 5000 -edge-sample 5000
```

`candidates` is the expensive one, because vertices must be read whole to discover which
properties exist. `skew` and `topology` are index-only and cost very little.

Point it at a restored copy rather than the production container if the account is already
throttling — a profiling run on a container at its RU ceiling will add to the problem, and
`profile` will report the 429s it caused.

---

## What is deliberately not here yet

Phase two, once a target key is agreed:

- **Change-feed copier** — container-to-container backfill that re-keys documents, resumable
  from a continuation token. The partition key of a Cosmos container cannot be changed in
  place, so any migration means a new container.
- **Derived key writer** — computes and writes the concatenated property for composite
  candidates during the copy.
- **Verification** — replay the same workload against the new container and diff the JSON
  bundles, so the projected saving can be checked against a measured one.
- **Dual-write and cutover** shims.

The projection above exists specifically to decide whether that work is worth doing.

---

## Layout

```
cmd/cosmoscope/          CLI
internal/config/         connection settings, endpoint derivation
internal/gremlinx/       TinkerPop driver wrapper; RU headers, executionProfile parsing
internal/cosmosql/       SQL plane: container facts, cross-partition queries
internal/graphmodel/     Cosmos' Gremlin document layout
internal/analyze/        skew, topology, candidates, workload, findings, projection
internal/report/         text and JSON rendering
workloads/               workload definitions
```

```bash
go test ./...
```

Tests cover the parsing and scoring logic against fixtures, so the judgement calls are
verifiable without an account.
