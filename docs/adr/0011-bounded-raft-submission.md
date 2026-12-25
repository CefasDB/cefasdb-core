# ADR 0011 — Bound outstanding writes per Raft group

Proposed for the Go server. The replication maintainers own this decision.

## Context

A group coalesces up to 128 ready writes and waits for the local application
of the committed proposal. While it waits, pending requests may fill the
1,024-slot submission queue. Independent writes can spend a disk round trip
waiting for earlier work. Increasing concurrency may also reduce coalescing
and increase the number of synchronous flushes.

## Decision

Keep the default width of one. With `-raft-quorum-sync` every voter uses
synchronous Pebble writes for its Raft log. Votes are synchronous without it
too: otherwise a crash of a majority could make them use a term twice, and Raft
tells the entries of its log apart only by index and term. The existing
state database sync setting is independent. Configure every voter the same
way. No change to the Raft transport, log bytes or client API is required.

Allow widths 2 to 4 via `-raft-apply-window` only with quorum sync enabled.
Keep one submitter per group. One resolver drains submitted futures in
order. Count the resolver, waiting futures and blocked producer toward the
limit. The server acknowledges a successful write after a majority commits
and the leader applies it. Shutdown drains the outstanding futures before
returning ownership of the input buffers. A timeout may have an unknown
outcome. Do not replay a partial multi-shard write automatically.

## Alternatives and risks

Independent submitters could reorder proposals. An unbounded window would
retain payloads during quorum loss. A slow disk can increase both commit
time and memory use. Directory and WAL sync tests must include process
recovery. A process crash does not simulate a device losing power.

## Verification and rollback

Measure confirmed writes per server CPU and p99 at equal offered load.
Stop admission if any voter diverges, a write fails, leadership becomes
unstable or p99 grows by more than 5%. Keep all data directories. Drain
traffic, restart one voter at a time with width one and retain quorum sync.
Confirm catch-up before restarting the next voter. For a binary rollback,
use a build providing the same durability or keep the cluster offline.
No existing cluster should use this experiment without independent review.
