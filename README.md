# cosmoscope

Partition and query-cost analysis for Azure Cosmos DB. Built to answer one question with
measurements instead of intuition:

> If we re-partitioned this container, how much RU — and how much money — would we get back?

This is a proof of concept. Phase one is **analysis only**: it reads, it never writes —
choosing the target partition key is the decision worth getting right, and it needs
evidence first. Phase two, the migration tooling (see [Migration](#migration) below), only
ever writes when explicitly told to: every write path is gated behind `-apply`, defaults to
a dry run, and refuses outright if source and destination resolve to the same container.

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
cosmoscope migrate copy  -key <spec>    copy a container into another, re-keying it
cosmoscope migrate check -key <spec>    verify a copy's integrity against its source
cosmoscope verify -before -after        offline diff of two captured analysis bundles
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
a migration projection. It also builds `indexAdvice`: whether the current policy indexes
every path, which properties the workload actually filters or projects on (parsed out of
`has()`/`values()`/`hasLabel()` calls), and a ready-to-apply include-list `indexingPolicy`
document built from those two things. `doctor` builds the facts-only version of the same
advice (no workload parsed, since it never runs one) — pass `-index-policy-out <path>` on
either command to write that policy straight to a file instead of digging it out of the
JSON bundle's `indexAdvice.recommendedPolicy` field. Without `-w` on `analyze` (or on
`doctor`, which never takes one) the written policy still covers the partition key and the
Gremlin system paths — see `docs/tuning/indexing-policy.README.md` for why each of those is
load-bearing — cosmoscope just says so on stderr rather than silently writing less than
asked for.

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

## Migration

Once a target key is chosen — with the candidates table and the projection above as the
evidence — `migrate copy` performs the backfill. The partition key of a Cosmos container
cannot be changed in place, so every migration means writing into a new container.

```bash
# 1. Dry run: no writes, just counts and a shape check.
./bin/cosmoscope migrate copy -to-account dest-acct -key tenantId+scanId

# 2. Real copy, into a scratch container first.
./bin/cosmoscope migrate copy -to-account dest-acct -key tenantId+scanId -apply

# 3. Integrity check: does the destination match the source?
./bin/cosmoscope migrate check -to-account dest-acct -key tenantId+scanId

# 4. Replay the workload against the destination and diff against the baseline.
./bin/cosmoscope analyze -w workloads/prod.yaml -account dest-acct -json -out after.json
./bin/cosmoscope verify -before before.json -after after.json
```

### Why a query pager, not the change feed

`migrate copy` pages the source with `SELECT * FROM c` and a continuation token, not the
Cosmos change feed. That is a considered choice, not a placeholder: a snapshot copy needs
resumable pages and idempotent writes, and the query pager gives both directly — a
continuation token resumes exactly where a crash left off, and every write is an
`UpsertItem`, safe to replay. The change feed gives neither for this job on its own: it
has no stable end (it is a live tail, not a bounded export) and it does not surface
deletes, so a change-feed-only copy could never converge to "done". It is the right tool
for a *delta* pass — mirroring writes that land after a snapshot copy has already run — and
is reserved for a future `migrate sync`, not for the initial backfill.

### `migrate copy`

**Destination.** The source is the `-account`/`-key`/`-database`/`-graph` connection every
other command uses. The destination is `COSMOS_TO_ACCOUNT`/`KEY`/`DATABASE`/`GRAPH`/
`SQL_ENDPOINT` in the environment, or the matching `-to-*` flags, falling back field by
field to the source's value — so a destination that only changes the graph id, say, does
not need every other setting repeated. `migrate copy` refuses to run at all if source and
destination resolve to the same container.

**The key.** `-key 'tenantId+scanId'` names the destination partition key as a `+`-joined
list of existing document properties. This is the same derived-key contract candidate
scoring uses (`analyze`'s "derived composite keys" and `migrate copy`'s re-keying share one
implementation, `graphmodel.CompositeKeyValue`, precisely so a projected `EdgeLocality`
number is still valid once the data has actually moved): each component's value is read
the same way, and the values are joined with `"|"`. A single property (`-key tenantId`) is
just the one-component case. `-key-prop` names the destination property the derived value
is written to; it must equal the destination container's actual partition key property, so
the flag exists mainly to catch a typo, not to redirect the write.

**Dry run by default.** Without `-apply`, nothing is written and no checkpoint directory is
created — the run pages through both phases (bounded by `-limit` pages per phase, `0` for
all) and reports the counts a real run would produce. `-apply` is the only thing that turns
on writes.

**Checkpointing.** A real run's progress lives in `-checkpoint <dir>` (default
`./.cosmoscope-copy-<dest-database>-<dest-graph>`):

- `checkpoint.json` — phase (`vertices`/`edges`/`done`), the source query's continuation
  token, and a fingerprint of the source, destination, key spec, and transform. Written
  atomically (temp file, fsync, rename), so a crash mid-write never leaves a torn file.
  Re-running the same command resumes from here automatically; a fingerprint mismatch
  refuses to resume rather than silently applying different rules to the tail of a copy
  than its head — pass `-restart` to discard the checkpoint and start over.
- `keymap.ndjson` — every vertex id's derived new partition key, append-only. It may run
  *ahead* of `checkpoint.json` (a crash between appending an entry and saving the
  checkpoint just means a resumed run re-derives and re-appends the same entry, which
  later-line-wins replay makes safe) but never behind, which is what makes the edges phase
  able to trust it as a cache instead of re-deriving every endpoint.
- `dangling.ndjson` — an audit line for every edge whose endpoint could not be resolved.

**Dangling edges.** An edge whose source or sink vertex is missing, or can't be re-keyed
(a component the key spec needs isn't on that document), is dangling. `-dangling skip`
(the default) drops it and logs it to `dangling.ndjson`; `-dangling fail` aborts the run on
the first one. `skip` is the default because a dangling edge is evidence the *source* data
was already inconsistent — one bad edge should not be able to abort an otherwise-good
migration.

**RU pacing.** `-max-ru <n>` caps the combined read+write RU/s the copier spends against the
account (source reads and destination writes share the one budget); `0` is unlimited.
Workers block when the budget is overdrawn rather than the copier tracking charges before
they're known — Cosmos only reports a request's cost after the fact.

**The moving-snapshot caveat.** `SELECT * FROM c` pages a live container: if the source is
still being written while `migrate copy` runs, the copy is a snapshot of a moving target,
not an instant. `StartTS` is recorded in the checkpoint as a watermark for exactly this
reason — either quiesce writes to the source for the run, or plan on a delta pass
afterward (see the change-feed note above) to catch what landed during the copy.

**Memory.** The in-memory keymap costs roughly 100 bytes per vertex (id plus derived key,
plus map overhead) held for the life of the run — call it ~100 MB at 1M vertices. That is
the practical ceiling on `migrate copy` today; a graph much larger than that needs the
keymap moved to disk-backed storage, not attempted as-is.

**`(id, newPartitionKey)` collisions.** Re-keying can put two previously-distinct documents
under the same `(id, newPartitionKey)` pair in the destination. `UpsertItem` — chosen
specifically because it is idempotent under crash-and-replay — resolves that silently: the
later write simply overwrites the earlier one, with no error the copier would see. This is
exactly what `migrate check`'s document-count comparison is for: a count mismatch that
isn't fully explained by the dangling-edge log is the signature of a collision, not proof
of data loss on its own — the sampled equivalence check (`-sample`, default 200 documents)
then confirms which.

### `migrate check`

Compares document counts per label between source and destination (vertex counts must
match exactly; edge counts may differ by exactly the recorded dangling-edge count), then
deep-compares a sample of documents — transformed the way `migrate copy` would have,
against a point read of the destination — for byte-for-byte equality once Cosmos' own
server properties are stripped. Point it at a checkpoint directory (`-checkpoint <dir>`)
to read the key spec and transform rules from there instead of repeating `-key`/`-key-prop`
by hand, and to subtract that run's dangling-edge count automatically.

### `verify`

Everything above measures the copy. `verify` measures whether the *migration goal* was
achieved: it diffs two `analyze -json` bundles — a baseline captured before the migration
and a second run against the destination, on the same workload — and reports which metrics
moved and in which direction (edge locality, partition skew, per-query RU and fan-out,
projected RU/s and monthly cost). It is entirely offline: no Cosmos connection, just two
JSON files. This is how the projection in `analyze`'s output, stated up front as an
estimate, gets checked against a measurement once the migration has actually happened.

### Recommended runbook

```
dry run  →  copy into a scratch container (-apply)  →  migrate check  →
replay the workload against the destination  →  verify -before -after
```

Dual-write and cutover shims — keeping the old and new containers in sync during a
transition window, then flipping traffic over — are still future work; nothing here
performs a live cutover.

---

## Layout

```
cmd/cosmoscope/          CLI
internal/config/         connection settings, endpoint derivation
internal/gremlinx/       TinkerPop driver wrapper; RU headers, executionProfile parsing
internal/cosmosql/       SQL plane: container facts, cross-partition queries
internal/graphmodel/     Cosmos' Gremlin document layout
internal/analyze/        skew, topology, candidates, workload, findings, projection, index advice
internal/migrate/        key derivation, document transform, checkpointing, copy, check
internal/verify/         offline before/after bundle comparison
internal/report/         text and JSON rendering
workloads/               workload definitions (example.yaml is annotated; prod.yaml is a
                         real-tenant baseline template — read its header before running it)
docs/tuning/             indexing policy template + rationale, query hygiene checklist
```

```bash
go test ./...
```

Tests cover the parsing and scoring logic against fixtures, so the judgement calls are
verifiable without an account.
