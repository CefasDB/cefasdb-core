# ADR 0013 — Transfer ownership of merged Raft payloads

Proposed for the Go replication package. This change affects the default
write path. It needs review independently of any experimental settings.

## Decision

The caller keeps its Pebble bytes immutable until Replicate returns. Validate
each batch separately, copy the first valid one into a proposal buffer and
append the remaining valid batches in queue order. Reject a malformed input
only to its writer. The encoder may retain this new buffer when compression
is skipped. Callers of Encode that lend mutable input still get a copy.

The prior DB-backed temporary batches copied every input before appending.
Reusing a caller buffer would expose queued entries to later mutations.
A shared pool would require a lifetime protocol with Raft.

For local MessagePack log reads above 256 KiB, raise the initial allocation
limit to 1 MiB to avoid repeated growth of large byte slices. This trades a
larger possible initial allocation for fewer copies. The encoding, network
decoder and maximum readable entry size stay unchanged.

## Verification and rollback

Compare merged bytes with Pebble, mutate inputs after merge, fuzz malformed
batches and read logs written with the original codec. Measure allocations
separately from full-server capacity. Stop on a byte mismatch, a lost
acknowledgement or a latency regression. Revert this change and rebuild.
Existing logs and snapshots need no conversion.
