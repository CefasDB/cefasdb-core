# ADR 0012 — Protect active primary keys during writes

Status: proposed for the Pebble adapter.

## Context

Put, delete, atomic updates, batches and TTL rechecks share 64 process-wide
locks. A batch takes the union of its keys' locks through the entire commit.
At 500 independent uniformly distributed keys the expected number occupied
is `64 × (1 − (63/64)^500)`, about 63.98. Disjoint batches can effectively
serialize while waiting for storage or replication. The full server
uses this adapter on each data shard.

## Decision

Enable with `cefasdb -storage-key-locks` at startup. The default remains
the legacy striped implementation. Each data DB configured this way
keeps one lock per active 64-bit primary-key hash. Use a process-local
random seed. A collision conservatively serializes both keys. Partition
the map of active locks and hold each partition mutex only for registration
and release. Count both holders and waiters. Remove the record after the
last user releases it. Never wait for a key while holding a map mutex.

Lock the union of checked and written keys, including condition-only keys.
Share these guards with read-modify-write and conditional deletes.
Sort and deduplicate lock identifiers before acquisition. Release in
reverse order. Preserve the original mutation order, all prior reads,
stream reservations and the lock scope through commit. FSM application
continues to bypass these locks. No wire, schema or durability change.

## Consequences and alternatives

Memory for lock records grows with distinct active keys. Maps can retain
capacity after a burst. Sorting adds work to large batches. Growing a
fixed stripe array alone retains false sharing as batch size grows.
Skipping locking on blind writes can invalidate concurrent conditions,
index deltas and TTL checks.

## Verification and rollback

Exercise a stalled commit, disjoint batches, repeated keys, inverse order,
waiting single writers and cleanup. Run the race detector and the existing
stream, conditional, TTL and index suites. Repeat the direct gRPC workload
with only the lock implementation varied. Before any rollout review CPU,
heap, write p99, errors and commit progress. Stop on ordering violations,
incorrect reads or growing retained lock records. Drain and restart with
the flag disabled or the previous server binary to revert. No data
rewrite is needed.
