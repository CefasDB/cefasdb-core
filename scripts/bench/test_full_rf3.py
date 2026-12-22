import unittest
from types import SimpleNamespace

import full_rf3 as bench


class TestFullServerMatrix(unittest.TestCase):
    def test_only_locks_and_window_change(self):
        opts = SimpleNamespace(cpus=list(range(16)), server="server")
        expected = {"A": (False, 1), "B": (True, 1), "C": (True, 2), "D": (True, 4)}
        for i in range(3):
            commands = []
            for name, (keyed, window) in expected.items():
                cmd = bench.node_command(opts, name, i, "/tmp/root")
                self.assertIn("-raft-quorum-sync", cmd)
                self.assertIn("-write-path-metrics", cmd)
                self.assertEqual("3", cmd[cmd.index("-replication-factor")+1])
                self.assertEqual("12", cmd[cmd.index("-shards")+1])
                self.assertEqual(keyed, "-storage-key-locks" in cmd)
                if keyed:
                    cmd.remove("-storage-key-locks")
                self.assertEqual(str(window), cmd.pop(cmd.index("-raft-apply-window")+1))
                commands.append(cmd)
            for cmd in commands:
                self.assertEqual(commands[0], cmd)

    def test_orders_balanced(self):
        for column in zip(*bench.ORDERS):
            self.assertCountEqual(bench.MODES, column)
        pairs = [(a,b) for row in bench.ORDERS for a,b in zip(row,row[1:])]
        self.assertCountEqual([(a,b) for a in bench.MODES for b in bench.MODES if a != b], pairs)

    def test_deltas_combine_voters_before_averaging(self):
        def payload(count, elapsed, small):
            lines = ["process_cpu_seconds_total 0.1", "go_memstats_alloc_bytes_total 10"]
            for stage in bench.STAGES:
                key = 'cefas_write_stage_seconds_'
                lines += [f'{key}count{{stage="{stage}"}} {count}',
                          f'{key}sum{{stage="{stage}"}} {elapsed}',
                          f'{key}bucket{{stage="{stage}",le="0.001"}} {small}',
                          f'{key}bucket{{stage="{stage}",le="0.01"}} {count}']
            return "\n".join(lines)
        before = [payload(1, .001, 1)]*3
        after = [payload(2, .002, 2), payload(4, .016, 1), before[2]]
        timings, _, _ = bench.stages(before, after)
        self.assertEqual(4, timings["lock"]["count"])
        self.assertAlmostEqual(4, timings["lock"]["mean_ms"])
        self.assertEqual(10, timings["lock"]["p99_bucket_ms"])
        with self.assertRaises(RuntimeError):
            bench.stages(before, before)

    def test_retries_or_incomplete_writes_fail(self):
        cfg = dict(Workers=64, ReservedCores=12, PayloadMode="random", PayloadBytes=256,
                   MeasureE2E=True, BatchSize=1, ShardParallelism=1, LatencySampleRate=1,
                   WriteAPI="put", WriteRate=0, Items=3)
        phase = dict(units=3, rpc_calls=3, latency_samples=3, write_attempts=3, errors=0)
        data = dict(config=cfg, phases=[phase], shards=[dict(id=1, leader_hint="n1")])
        self.assertEqual(phase, bench.check_load(data, {1:"n1"}, "put", 3, 0))
        for field, value in (("units", 1), ("errors", 1), ("write_attempts", 4), ("latency_samples", 2)):
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                bad = {**data, "phases":[{**phase, field:value}]}
                bench.check_load(bad, {1:"n1"}, "put", 3, 0)

    def test_rate_miss_invalidates_all_comparisons(self):
        rows = [dict(pair=pair, mode=m, api="batch", rate=5000, matched=True,
                     throughput=5000, per_cpu=5000/12, p99=3, cpu_us_item=1, bytes_item=10,
                     timings={s:dict(mean_ms=1) for s in bench.STAGES})
                for pair, order in enumerate(bench.ORDERS, 1) for m in order]
        rows[0]["matched"] = False
        result = bench.summarize(rows)["batch-5000"]
        self.assertFalse(result["comparable"])
        self.assertEqual({}, result["comparisons"])
        with self.assertRaises(ValueError):
            bench.summarize(rows[1:])
