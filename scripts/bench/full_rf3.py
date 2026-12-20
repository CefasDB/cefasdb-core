#!/usr/bin/env python3
"""Disposable Linux loopback matrix using the full cefasdb server and gRPC client."""
import argparse
import contextlib
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import random
import re
import statistics
import subprocess
import tempfile
import time
import urllib.request

MODES = {"A": (False, 1), "B": (True, 1), "C": (True, 2), "D": (True, 4)}
NODES = range(3)


def ratio_ci(candidate, reference):
    if len(candidate) != len(reference) or not candidate or min(candidate + reference) <= 0:
        raise ValueError("invalid pairs")
    rng = random.Random(42)
    pairs = list(zip(candidate, reference))
    def estimate(rows):
        a, b = zip(*rows)
        return statistics.median(a)/statistics.median(b)
    if len(pairs) < 2:
        return dict(ratio=estimate(pairs), low95=None, high95=None)
    sample = sorted(estimate(rng.choices(pairs, k=len(pairs))) for _ in range(10000))
    return dict(ratio=estimate(pairs), low95=sample[249], high95=sample[9750])


def thread(tid):
    path = Path(f"/proc/{tid}")
    status = dict(line.split(":", 1) for line in (path/"status").read_text().splitlines() if ":" in line)
    migrations = None
    if (path/"sched").is_file():
        for line in (path/"sched").read_text().splitlines():
            if line.split(":")[0].strip() == "se.nr_migrations":
                migrations = int(line.split(":")[1])
    return dict(mask=sorted(os.sched_getaffinity(tid)), migrations=migrations,
                voluntary=int(status["voluntary_ctxt_switches"]),
                involuntary=int(status["nonvoluntary_ctxt_switches"]),
                start=(path/"stat").read_text().rsplit(")", 1)[1].split()[19])


def delta(before, after):
    if before["owners"] != after["owners"]:
        raise RuntimeError("worker replaced during measurement")
    common = [t for t, stats in before["threads"].items()
              if stats["start"] == after["threads"].get(t, {}).get("start")]
    if not all(tid in common for _, tid in before["owners"].values()):
        raise RuntimeError("owner thread lost during measurement")
    result = {}
    for key in ("migrations", "voluntary", "involuntary"):
        values = [(after["threads"][t][key], before["threads"][t][key]) for t in common]
        result[key] = None if any(None in v for v in values) else sum(a-b for a, b in values)
    return result


def addr(port, i):
    return f"127.0.0.1:{port+i}"


def peers(port, prefix=""):
    return ",".join(f"n{i+1}={prefix}{addr(port,i)}" for i in NODES)


def pinned(cpus, cmd):
    return ["taskset", "-c", ",".join(map(str, cpus)), *cmd]


def get(i, path, port=18100, timeout=4):
    with urllib.request.urlopen("http://" + addr(port, i) + path, timeout=timeout) as resp:
        return resp.read()


def save(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def node_command(opts, mode, i, root):
    keyed, width = MODES[mode]
    args = [opts.server, "-data", str(Path(root) / str(i)), "-raft-bootstrap",
            "-raft-id", f"n{i+1}", "-mux", addr(18300, i), "-http", addr(18100, i),
            "-grpc", addr(18200, i), "-shards", "12", "-replication-factor", "3",
            "-raft-peers", peers(18300), "-raft-http-peers", peers(18100, "http://"),
            "-raft-grpc-peers", peers(18200), "-raft-quorum-sync",
            "-raft-apply-window", str(width), "-write-path-metrics",
            "-storage-changelog-mode", "streams-only", "-raft-snapshot-entries", "65536",
            "-raft-heartbeat-timeout", "1s", "-raft-election-timeout", "1s",
            "-raft-leader-lease-timeout", "500ms", "-raft-commit-timeout", "10ms",
            "-raft-apply-timeout", "10s", "-pprof-addr", addr(18400, i)]
    if keyed:
        args.append("-storage-key-locks")
    return pinned(opts.cpus[4*i:4*i+4], args)


@contextlib.contextmanager
def servers(cmds, out):
    procs = []
    save(out/"commands.json", cmds)
    try:
        for i, cmd in enumerate(cmds):
            with (out/f"node{i}.log").open("wb") as log:
                procs.append(subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT,
                                              env=dict(os.environ, GOMAXPROCS="4")))
        yield procs
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


@contextlib.contextmanager
def cluster(opts, mode, out):
    with tempfile.TemporaryDirectory(prefix="full-rf3-") as root:
        cmds = [node_command(opts, mode, i, root) for i in NODES]
        with servers(cmds, out) as procs:
            yield procs


def load(opts, out, api, name, items, rate=0, verify=False):
    args = [opts.load, "-nodes", peers(18200), "-items", str(items), "-table", name,
            "-write-api", api, "-workers", "64", "-read-workers", "64", "-batch-size", "500",
            "-payload-bytes", "256", "-payload-mode", "random", "-mixed-duration", "0s",
            "-write-rate", str(rate), "-measure-e2e", "-latency-sample-rate", "1",
            "-progress", "0s", "-rpc-timeout", "10s", "-reserved-cores", "12"]
    if verify:
        args.append("-verify-only")
    else:
        args += ["-json-output", str(out/(name+".json"))]
    with (out/"client.log").open("ab") as log:
        subprocess.run(pinned(opts.cpus[12:16], args), stdout=log, stderr=subprocess.STDOUT,
                       env=dict(os.environ, GOMAXPROCS="4"), timeout=240, check=True)


def settings(out, mode):
    keyed, width = MODES[mode]
    want = dict(quorum_sync=True, apply_window=width, key_locks=keyed, write_metrics=True)
    for i in NODES:
        lines = (out/f"node{i}.log").read_text().splitlines()
        event = next(json.loads(line) for line in lines if '"msg":"write settings"' in line)
        if any(event.get(k) != v for k, v in want.items()):
            raise RuntimeError(f"wrong settings on node {i}: {event}")


def current(out, tag, procs):
    owners = {}
    data = []
    for i in NODES:
        if procs[i].poll() is not None:
            raise RuntimeError(f"node {i} stopped")
        payload = get(i, "/metrics").decode()
        (out/f"{tag}-{i}.prom").write_text(payload)
        for key in re.findall(r'^cefas_raft_is_leader\{shard="(\d+)"\} 1$', payload, re.M):
            if int(key) in owners:
                raise RuntimeError("duplicate leader")
            owners[int(key)] = f"n{i+1}"
        data.append(payload)
    return owners, data


def ready(out, mode, procs):
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        if any(p.poll() is not None for p in procs):
            raise RuntimeError("server failed during startup")
        try:
            status = [json.loads(get(i, "/v1/cluster/status")) for i in NODES]
            if any(s.get("shardCount") != 12 for s in status):
                continue
            shards = status[0]["shards"]
            if any(s["shards"] != shards for s in status):
                continue
            if any(set(sh["voters"]) != {"n1","n2","n3"} for sh in shards):
                raise RuntimeError("placement does not use all three voters")
            wanted = {sh["id"]:sh["leaderHint"] for sh in shards}
            if len(wanted) == 12 and current(out, "ready", procs)[0] == wanted:
                settings(out, mode)
                save(out/"status.json", status)
                return wanted
        except (OSError, ValueError):
            pass
        time.sleep(.25)
    raise RuntimeError("leaders did not settle")


STAGES = ("lock", "prepare", "queue", "merge", "submit", "wal", "quorum", "apply", "replicate")


def schedule_sample(procs):
    sample = dict(owners={}, threads={})
    for i, p in enumerate(procs):
        sample["owners"][i] = (p.pid, p.pid)
        for task in Path(f"/proc/{p.pid}/task").iterdir():
            t = int(task.name)
            try:
                sample["threads"][t] = thread(t)
            except (FileNotFoundError, ProcessLookupError):
                if t == p.pid:
                    raise
    return sample


def counters(payloads):
    totals = {}
    for payload in payloads:
        for k, val in re.findall(r'^(cefas_write_stage_seconds_(?:sum|count|bucket)\{[^}]+\}|process_cpu_seconds_total|go_memstats_alloc_bytes_total) (\S+)', payload, re.M):
            totals[k] = totals.get(k, 0) + float(val)
    return totals


def stages(before, after):
    a, b = counters(before), counters(after)
    diff = {k:v-a[k] for k,v in b.items()}
    results = {}
    for stage in STAGES:
        label = 'stage="' + stage + '"'
        count = diff['cefas_write_stage_seconds_count{'+label+'}']
        total = diff['cefas_write_stage_seconds_sum{'+label+'}']
        if count <= 0 or total < 0:
            raise RuntimeError("missing samples: " + stage)
        buckets = sorted((float(k.split('le="')[1].split('"')[0]), v) for k,v in diff.items()
                         if label in k and '_bucket{' in k)
        results[stage] = dict(count=int(count), mean_ms=1000*total/count,
                              p99_bucket_ms=1000*next(le for le,v in buckets if v >= .99*count))
    return results, diff["process_cpu_seconds_total"], diff["go_memstats_alloc_bytes_total"]


def check_load(data, wanted, api, volume, rate):
    phase = data["phases"][0]
    cfg = data["config"]
    expected = dict(Workers=64, ReservedCores=12, PayloadMode="random", PayloadBytes=256,
                    MeasureE2E=True, BatchSize=1 if api=="put" else 500, ShardParallelism=1,
                    LatencySampleRate=1, WriteAPI=api, WriteRate=rate, Items=volume)
    if any(cfg.get(k) != v for k,v in expected.items()):
        raise RuntimeError(f"client drift {cfg}")
    if {s["id"]:s["leader_hint"] for s in data["shards"]} != wanted:
        raise RuntimeError("placement changed")
    if phase["units"] != volume or phase["errors"] or phase["write_attempts"] != phase["rpc_calls"]:
        raise RuntimeError(f"incomplete writes or retries: {phase}")
    if phase["latency_samples"] != phase["rpc_calls"] or (api == "put" and phase["rpc_calls"] != volume):
        raise RuntimeError("wrong RPC or sample count")
    return phase


def measure(opts, out, procs, wanted, api, volume, rate):
    tag = api + ("Matched" if rate else "Capacity")
    owners, before = current(out, tag+"Start", procs)
    if owners != wanted:
        raise RuntimeError("leader changed before trial")
    first = schedule_sample(procs)
    load(opts, out, api, tag, volume, rate)
    switches = delta(first, schedule_sample(procs))
    owners, after = current(out, tag+"End", procs)
    if owners != wanted:
        raise RuntimeError("leader changed during trial")
    phase = check_load(json.loads((out/(tag+".json")).read_text()), wanted, api, volume, rate)
    timings, cpu, alloc = stages(before, after)
    for stage in ("lock", "prepare", "queue", "replicate"):
        if timings[stage]["count"] != phase["rpc_calls"]:
            raise RuntimeError(f"{stage} sample count differs from confirmed calls")
    result = dict(api=api, rate=rate, volume=volume, calls=phase["rpc_calls"], switches=switches,
                  throughput=phase["throughput_per_second"], per_cpu=phase["units_per_second_per_core"],
                  p99=phase["latency_p99_ms"], seconds=phase["elapsed_seconds"],
                  cpu_us_item=cpu*1e6/volume, bytes_item=alloc/volume, timings=timings)
    print(out.name, tag, round(result["throughput"]), "p99", round(result["p99"], 2),
          "ms", {k:round(v["mean_ms"],3) for k,v in timings.items()}, flush=True)
    return result


# Four balanced orders. Each setting occupies each position once and follows
# each other setting once. All variants use the same API order within a round.
ORDERS = ("ABDC", "BCAD", "CDBA", "DACB")


def trial(opts, pair, mode):
    out = opts.out / f"{pair+1}-{mode}"
    out.mkdir()
    rows = []
    with cluster(opts, mode, out) as procs:
        wanted = ready(out, mode, procs)
        masks = [sorted(os.sched_getaffinity(p.pid)) for p in procs]
        if masks != [opts.cpus[4*i:4*i+4] for i in NODES]:
            raise RuntimeError("server CPU mask drift")
        save(out/"cpus.json", masks)
        load(opts, out, "batch", "WarmBatch", 10000)
        load(opts, out, "put", "WarmPut", 2000)
        plans = [("batch", opts.batch_items, 0), ("put", opts.put_items, 0),
                 ("batch", opts.batch_rate*opts.seconds, opts.batch_rate),
                 ("put", opts.put_rate*opts.seconds, opts.put_rate)]
        if opts.matched_only:
            plans = [p for p in plans if p[2] and opts.matched_only in (p[0], "both")]
        if pair % 2:
            plans.reverse()
        # Create separate empty tables before starting the metric intervals.
        for api, _, rate in plans:
            load(opts, out, api, api+("Matched" if rate else "Capacity"), 0)
        offsets = [(out/f"node{i}.log").stat().st_size for i in NODES]
        for api, volume, rate in plans:
            row = measure(opts, out, procs, wanted, api, volume, rate)
            row.update(pair=pair+1, mode=mode, matched=not rate or abs(row["throughput"]/rate-1) <= .02)
            rows.append(row)
        for api, volume, rate in plans:
            load(opts, out, api, api+("Matched" if rate else "Capacity"), volume, verify=True)
        if current(out, "verified", procs)[0] != wanted:
            raise RuntimeError("leader changed during verification")
        for i in NODES:
            log = (out/f"node{i}.log").read_bytes()[offsets[i]:]
            if re.search(b"entering (leader|candidate|follower) state|lost leadership", log):
                raise RuntimeError(f"leadership change on n{i+1}")
    save(out/"verified.json", rows)
    print(out.name, "verified", sum(r["volume"] for r in rows), "items on each voter", flush=True)
    return rows


def summarize(rows):
    """Use paired rounds, never condition the p99 verdict on a favorable subset."""
    summary = {}
    for api, rate in sorted({(r["api"], r["rate"]) for r in rows}):
        trials = [r for r in rows if r["api"] == api and r["rate"] == rate]
        values = {}
        for mode in MODES:
            group = sorted((r for r in trials if r["mode"] == mode), key=lambda r:r["pair"])
            if [r["pair"] for r in group] != list(range(1, len(ORDERS)+1)):
                raise ValueError(f"incomplete or duplicate rounds for {mode}")
            values[mode] = group
        metric = "p99" if rate else "per_cpu"
        valid = all(r["matched"] for r in trials)
        results = dict(comparable=valid, metric=metric, medians={}, comparisons={})
        for mode, group in values.items():
            med = {k:statistics.median(r[k] for r in group)
                   for k in ("throughput", "per_cpu", "p99", "cpu_us_item", "bytes_item")}
            med["stage_ms"] = {k:statistics.median(r["timings"][k]["mean_ms"] for r in group)
                               for k in STAGES}
            results["medians"][mode] = med
        if valid:
            for ref, mode in (("A", "B"), ("B", "C"), ("B", "D")):
                results["comparisons"][mode+"/"+ref] = ratio_ci(
                    [r[metric] for r in values[mode]], [r[metric] for r in values[ref]])
        summary[f"{api}-{rate}"] = results
    return summary


def allocation_snapshot(out, tag):
    # Flush pending allocation samples at the boundaries of the diagnostic
    # workload. Never request GC on a measured capacity or latency server.
    def capture(i):
        for _ in range(2):
            get(i, "/debug/pprof/heap?gc=1", 18400, 15)
        (out/f"node{i}.{tag}").write_bytes(get(i, "/debug/pprof/allocs", 18400, 15))

    with ThreadPoolExecutor(max_workers=3) as pool:
        list(pool.map(capture, NODES))


def profile_api(opts, api, volume):
    """Use a separate cluster per API to isolate heap samples across GC cycles."""
    out, mode = opts.out/api, opts.profile
    out.mkdir()
    name = api+"Profile"
    with tempfile.TemporaryDirectory(prefix="profile-rf3-") as root:
        cmds = [node_command(opts, mode, i, root) for i in NODES]
        with servers(cmds, out) as procs:
            wanted = ready(out, mode, procs)
            load(opts, out, api, name, 0)
            allocation_snapshot(out, "before")
            with ThreadPoolExecutor(max_workers=4) as pool:
                client = pool.submit(load, opts, out, api, name, volume)
                time.sleep(.2)
                captures = [pool.submit(get, i, "/debug/pprof/profile?seconds=2", 18400, 10)
                            for i in NODES]
                for i, capture in enumerate(captures):
                    (out/f"node{i}.profile").write_bytes(capture.result())
                client.result()
            phase = check_load(json.loads((out/(name+".json")).read_text()), wanted, api, volume, 0)
            if phase["elapsed_seconds"] < 2.3:
                raise RuntimeError(f"raise {api} volume to cover the profile interval")
            allocation_snapshot(out, "after")
            print("profiled", api, volume, flush=True)
            for proc in procs:
                proc.kill()
            for proc in procs:
                proc.wait(timeout=10)
        after = out/"restart"
        after.mkdir()
        with servers(cmds, after) as procs:
            if ready(after, mode, procs) != wanted:
                raise RuntimeError("unexpected placement after restart")
            load(opts, after, api, name, volume, verify=True)
            print("recovered", api, volume, "on all three voters", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True)
    parser.add_argument("--load", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--batch-items", type=int, default=150000)
    parser.add_argument("--put-items", type=int, default=20000)
    parser.add_argument("--batch-rate", type=int, default=15000)
    parser.add_argument("--put-rate", type=int, default=1000)
    parser.add_argument("--seconds", type=int, default=6)
    extra = parser.add_mutually_exclusive_group()
    extra.add_argument("--profile", choices=MODES, help="profile one variant separately and verify after SIGKILL")
    extra.add_argument("--matched-only", choices=("batch", "put", "both"),
                        help="repeat a complete matched-load series on fresh clusters")
    opts = parser.parse_args()
    opts.cpus = sorted(os.sched_getaffinity(0))
    if len(opts.cpus) < 16 or min(opts.batch_items, opts.put_items, opts.batch_rate, opts.put_rate, opts.seconds) < 1:
        parser.error("requires 16 Linux CPUs and positive sizes and rates")
    opts.out.mkdir(parents=True)
    hashes = {p: hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in (opts.server, opts.load)}
    save(opts.out/"config.json", {**vars(opts), "out": str(opts.out), "orders": ORDERS, "sha256": hashes})
    if opts.profile:
        profile_api(opts, "batch", opts.batch_items)
        profile_api(opts, "put", opts.put_items)
        return
    rows = []
    for pair, order in enumerate(ORDERS):
        for mode in order:
            rows += trial(opts, pair, mode)
            save(opts.out/"results.json", rows)
    save(opts.out/"summary.json", summarize(rows))


if __name__ == "__main__":
    main()
