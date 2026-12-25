# ADR 0005 — Global Secondary Indexes

## Status

Accepted (Phase 1 / catalog only). Phases 2-6 follow and lock their
own implementation details in this same ADR.

## Context

CefasDB today ships two index families that look superficially
alike but solve different problems:

- **Native GSI** (DynamoDB-style) — index entries co-locate with
  the base row in the same pebble shard. Cheap on write; reads that
  do *not* carry the base partition key fan out across every shard.
- **Local plugin indexes** (epic #475, shipped) — per-node sketch
  state (bloom / hll / geohash / ANN) joined via `Replica.QueryIndex`
  fanout. Read-side aggregation.

[ScyllaDB's "Global" secondary index](https://docs.scylladb.com/manual/stable/features/secondary-indexes.html)
is a third shape: the **index has its own partitioning**, keyed by
the indexed value. A read against that value lands on exactly one
shard; the cost is paid on the write — every base mutation may
cross-shard hop to the index's owning shard.

Materialized views (#488) already proved the cross-shard cascade
infrastructure (#535 / #537), so the engineering risk for GSI is
mostly DDL plumbing and one new code path on the read side.

## Decisions (locked here, refined per phase)

### 1. New catalog object: `GlobalIndexDescriptor`

| Field | Purpose |
|---|---|
| `Name` | unique identity across tables / views / indexes |
| `BaseTable` | the source rows |
| `IndexedColumn` | the value that becomes the index's partition key |
| `ProjectedColumns` | columns inlined in the index entry; non-projected reads pay one extra base `GetItem` |
| `Shards`, `ReplicationFactor` | per-index placement (Phase 5 / #514); zero inherits from base |
| `Status` | building / active / failed / paused |
| `Paused` | admin pause flag (#515) |

Persisted on shard 0 under `KeyGlobalIndex(name)`.

### 2. DDL grammar

```
CREATE INDEX idx_email AS GLOBAL ON Users (email)
  [PROJECT (id, name)]
  [WITH SHARDS=N [, REPLICATION_FACTOR=R]]

DROP INDEX idx_email
```

`AS GLOBAL` disambiguates from the existing native GSI (which is
declared on `CreateTable`). The grammar will accept other index
shapes (`AS LOCAL`, etc.) without a parser break the day they
arrive.

### 3. Write semantics

EAGER, blocking, cross-shard cascade. The Phase 2 hook fires on
PutItem / BatchWriteItem / UpdateItem / DeleteItem before the
response returns — covering all four upfront avoids the #507 gap
we hit on MV.

Pointer-only entries (`<base_pk, projection>`); non-projected
reads pay one extra `GetItem`. Async + queued maintenance is a
follow-up ADR once we have a workload that demands it.

### 4. Read semantics

`Query` against the index partition key routes directly to the
index's owning shard — no fanout. Phase 3 / #512.

### 5. Backward compatibility

Existing native GSI keeps working. The two shapes are independently
declared and independently maintained. The query planner picks the
GLOBAL index when the request names it explicitly; falling back to
native GSI / scan is unchanged.

### 6. Acceptance gates

- Phase 1 (this PR): catalog round-trips, DDL parses, gRPC RPCs
  available. No write hook firing yet.
- Phase 2: base mutation produces an index entry on the right shard
  before returning.
- Phase 3: query landing on one shard.
- Phase 4: backfill of a populated base; resumable / idempotent.
- Phase 5: independent placement.
- Phase 6: pause / resume / rebuild + bench guardrail.

The end-to-end bench target (locked here): base-write throughput
regression with one GLOBAL index attached ≤ 15% on the 8-node
RF=3 cluster. Higher than the MV target because every base mutation
crosses a shard.

## Out of scope (for the epic)

- Strongly-consistent reads against a stale index.
- Indexes on materialized views.
- `ALTER INDEX` (drop + recreate in v1).
- Index on the index (no recursion).

## References

- Epic #509.
- ADR 0003 (materialized views) — same architectural family.
- #535 / #537 — cross-shard cascade plumbing reused for the write
  hook.

## 2026-12-23 amendment (accepted 2026-12-25): an entry stays with its base row

This replaces decisions 3 and 4 and the gates of phases 2 and 3 above. It turns an accepted
decision around, so it needed its own approval. The maintainer gave it on 2026-12-25, after the
code was merged with #624.

### What was wrong

The entry of a row was on the shard of the indexed value. A write of the base row and the
write of its entry were therefore two writes, to two Raft groups:

- An error, a crash or a new leader between them left the index wrong for good, and the
  client got an error for a row that was stored.
- Two writes of the same row could change the index in the opposite order.
- Each API had to call the hook. Four gRPC calls did. SQL, HTTP writes, transactions,
  `AtomicUpdate`, TTL deletions and `DROP TABLE` did not.
- A split or a range move of the index's shard did not take the entries along.

### Decision

The entry of a row is on the shard of that row, and is written in the same Pebble batch, so
in the same Raft entry. The storage adapter adds it to every batch that changes a row
(`internal/storage/adapter/pebble/derive.go`), so no API can forget it. It moves with the
row in a split or a range move.

A query of an index asks one replica of each shard and merges the answers in the order of
the keys. With `LIMIT n` it asks each shard for its share of n rows and a little more. A
query fails if a shard cannot be reached; it never leaves rows out silently.

An index still has its own keys, `cefas/t/<index>/d/<key>`, apart from the native GSI.
Independent placement (phase 5) has no meaning any more: `SHARDS` and `REPLICATION_FACTOR`
are accepted and have no effect, as before.

### Alternatives

- **Two-phase commit** between the shard of the row and that of the entry. A read asks one
  shard. A write takes two more rounds of consensus, holds locks on both shards meanwhile,
  and needs recovery for a coordinator that dies.
- **An outbox**: the base batch also stores what is to be done, and a worker does it on the
  other shard. A read asks one shard. The index lags, so this is not EAGER; it would be a
  separate mode, for indexes that are read much more often than they are written.
- **Keep the hook and repair in the background.** The index is wrong between two repairs,
  and nobody can tell when.

### What it costs

Three nodes with RF 3 and three shards of data on one computer (Apple M1 Max), each kind of
table in a new cluster: 100,000 new rows of 300 bytes, then 100,000 changes that give a row
another indexed value, from 16 clients. The index has all columns. The numbers are the
average of two runs, and say how much more a write costs than in a table without an index
or a view. CPU is that of all nodes until their compactions have ended.

| Global index | before | now |
|---|---|---|
| CPU, new row | +57% | +12% |
| CPU, changed row | +57% | +23% |
| Latency of one client | +50% | +5% |
| Throughput, new rows | -28% | -17% |
| Throughput, changed rows | -31% | -27% |

An EAGER view costs the same as an index. One with a `COUNT` went from +110% to +23% (new
row) and from +189% to +32% (changed row). The nodes write more to the disk than before,
3.6 KB for a new row instead of 2.2: all three replicas have the entries now, not one node.

On one node without shards an index costs +21% CPU (+29% before) and a view +17% (+29%). A
`COUNT` view costs a little more than before, +35% (+29%) and for changes +69% (+52%), and
answers 40,000 reads a second instead of 59,000: it now knows what each row added.

| `Query` of an index, `LIMIT 50` | 3 shards of data | 8 shards of data |
|---|---|---|
| Latency of one client | 0.39 ms | 0.46 ms |
| 32 clients | 12,100/s | 10,200/s |

Before, one node in three answered in about 0.5 ms, and the others answered with no rows.

The target of at most 15% less throughput with one index is for the cluster with 8 nodes,
where it has not been measured. Throughput on one computer says little about it: there the
compactions of all nodes compete for the same cores.

### Consequences

- A read of an index costs one request per shard. With many shards and few rows per value
  that is more work than one request to one shard. The outbox above remains possible later:
  the entries are derived, so a rebuild can put them anywhere.
- An index is available on a node only while a replica of every shard can be reached.
- Entries that an earlier version wrote are not used any more. Each index is rebuilt once,
  after every node runs this version.
