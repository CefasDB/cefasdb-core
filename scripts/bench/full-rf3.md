# Full-server RF3 write matrix

Use `full_rf3.py` on an otherwise idle Linux machine. It starts three
disposable **cefasdb** processes, including the usual gRPC handlers,
placement, storage adapter, Raft and Pebble. All addresses are loopback.
Run in a private network namespace with no other users. HTTP, gRPC,
metrics and profiling endpoints have no authentication in this experiment.

## Server settings

All settings are opt-in. Use fresh, disposable roots and the same binary and
settings on all voters for a comparison.

| Flag | Default | Effect |
| --- | --- | --- |
| `-raft-quorum-sync` | false | Persist the Raft WAL and stable term/vote updates synchronously on each voter. A successful write still waits for majority commit and local application. This flag is independent of `-fsync` on the state database. |
| `-raft-apply-window` | 1 | Maximum merged proposals outstanding per group. Widths 2 through 4 require `-raft-quorum-sync`. A single producer preserves order and a FIFO resolver completes each proposal. |
| `-storage-key-locks` | false | Per-DB active primary-key locks held through the write. The default uses 64 process-wide stripes. |
| `-write-path-metrics` | false | Add `cefas_write_stage_seconds` to `/metrics`. Requires metrics. Installs the process-wide HashiCorp metrics sink at startup. |

| Variant | Storage locking | Raft window |
| --- | --- | ---: |
| A | Stripes | 1 |
| B | Active keys | 1 |
| C | Active keys | 2 |
| D | Active keys | 4 |

## Run

Requirements include Go, Python 3, Linux procfs, taskset and at least 16
available logical CPUs. Use a new output directory per command. Run each
command to completion before starting the next one. The harness refuses
to overwrite a previous run.

```sh
work=$(mktemp -d)
go build -o "$work/cefasdb" ./cmd/cefasdb
go build -o "$work/cefas-route-loadtest" ./cmd/cefas-route-loadtest
run_full_rf3() {
  python3 -B scripts/bench/full_rf3.py \
    --server "$work/cefasdb" --load "$work/cefas-route-loadtest" "$@"
}

run_full_rf3 --out "$work/matrix"
run_full_rf3 --out "$work/lower" --matched-only batch --batch-rate 5000 --seconds 8
```

The runner takes the first 16 CPUs in its affinity mask. Each node has a
separate four-CPU mask and the client uses the remaining four CPUs.
Replicas share the node's CPUs. The reported per-CPU denominator covers
the 12 server CPUs. VM CPUs may share physical resources. This experiment
cannot establish physical-core affinity or compare Seastar with Go.

Each trial starts fresh processes and stores, waits for the expected
leaders, warms both APIs and creates separate empty tables outside the
measurement. There are 12 Raft groups, including group 0 for metadata.
The client routes 500-item batches to the 11 data groups sequentially.
Put workloads issue one PutItem RPC per item. Both use 64 workers, 256
random payload bytes, synchronous Raft storage and identical CPU masks.
The four balanced orders are ABDC, BCAD, CDBA and DACB. Each variant
occupies each position once. Workload order reverses in alternating rounds.

By default each trial measures 150,000 batch items and 20,000 single
items at saturation. Separate six-second runs target 15,000 batch items/s
and 1,000 puts/s. For sustained runs increase `--batch-items`, `--put-items`
and `--seconds` consistently. The p99 is sampled for every RPC from scheduled
emission until completion, including queueing, routing and earlier parts of
the batch. It is distinct from the latency of the last RPC of each batch.

The harness checks node settings, ownership, all attempted writes and
local reads of every expected key and value on every voter. An error, retry,
leader change or read mismatch stops the run. A miss of the target rate by
more than 2% is retained and marks the whole fixed-rate comparison invalid.
Rerun all variants at a sustainable rate in a fresh directory. Keep the
original results. No timeouts are replayed by the harness.

`results.json` contains only verified trials. `summary.json` gives medians
and paired bootstrap ratios of medians for B/A, C/B and D/B. Four rounds
are exploratory. Each trial directory retains local settings, leader checks,
raw Prometheus snapshots, client reports and logs. CPU time and allocation
deltas include all three server processes and their background work.
Context switches cover threads present at both sampling boundaries.

## Timings and profiles

Histogram counts and sums are subtracted across the measurement interval
and combined across the three nodes. The reported p99 bucket is an upper
bound. Stages have different denominators and **overlap**.

| Stage | Event |
| --- | --- |
| lock | Time acquiring the primary-key guard, including ordering and registration |
| prepare | After guard acquisition through batch construction before commit, including any prior-value reads |
| queue | Replicate request through the ready-writer drain, including admission backpressure |
| merge | Merge and encode one proposal |
| submit | Time inside Raft.Apply to obtain the future |
| wal | Pebble Set or batch commit for Raft log persistence on each voter, including sync in this matrix |
| quorum | HashiCorp Raft commitTime on the leader, from dispatch through observing majority commit, including local WAL |
| apply | Raft FSM command application on each voter |
| replicate | Entire local Replicate wait including queue, quorum and completion of local apply |

Profile each API in a separate cluster. For each workload, the following
command profiles B on all three nodes, kills only its three child processes
after confirmed writes, restarts with the same stores, and reads each value
from all three voters. This checks a process crash with the OS running.
It cannot demonstrate survival of physical power loss.

```sh
run_full_rf3 --out "$work/profiles" --profile B --batch-items 600000 --put-items 50000
for api in batch put; do
  dir="$work/profiles/$api"
  for i in 0 1 2; do
    go tool pprof -proto -base "$dir/node$i.before" "$dir/node$i.after" > "$dir/node$i.allocs"
  done
  go tool pprof -top -cum "$work/cefasdb" "$dir"/*.profile
  go tool pprof -top -sample_index=alloc_space "$work/cefasdb" "$dir"/*.allocs
done
```

The CPU profiler samples two seconds per node. Allocation samples span
each full workload. The diagnostic uses GC at both allocation boundaries
and subtracts the baseline for each voter. Increase the item counts
if the client finishes too quickly. Never mix profiled rates into the matrix.

## Interpreting a run

Compare the medians of all four paired rounds for each API. Report p99
only if every variant met the same offered rate. Keep individual writes
separate from batch items per second. The acceptance criteria for evaluating
a replacement engine are at least 20% more confirmed writes per reserved
physical core with at most 5% higher p99 at matched load and equal durability.
This matrix evaluates Go settings alone.

At the first failed readback, suspend new trials and retain client logs,
leader snapshots and per-stage counters. Within five minutes, identify the
affected voter and the last successful check. Within fifteen minutes,
compare proposal counts and lock, queue, WAL, quorum and apply times across
voters. Within an hour, reproduce on fresh roots with the same inputs,
striped locks and width one. Preserve quorum sync on all voters. A p99
regression above 5% also blocks promotion. The harness removes temporary
stores on exit. It keeps the reports in the requested output directory.

See [locking](../../docs/adr/0012-primary-key-locking.md),
[proposal ownership](../../docs/adr/0013-raft-batch-ownership.md) and
[bounded submission](../../docs/adr/0011-bounded-raft-submission.md).
