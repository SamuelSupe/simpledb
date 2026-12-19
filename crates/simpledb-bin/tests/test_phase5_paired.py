"""Regression checks for the native matched performance gates."""

import json
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

from native_bench import costs, operation_stats, write_stalls
from phase5_paired import failed_run, split_evidence
from phase5_summary import paired_gate, ready_costs
from phase5_profile import point_coverage, profile


def row():
    return dict(
        kind="B",
        name="test",
        baseline=["two_phase"],
        scenario="oltp",
        changes=0,
        settings={},
        topology={"1": [(2, 3, [1, 2, 3])]},
        final={},
    )


class PairedTest(unittest.TestCase):
    def test_reconciled_failure_keeps_rejections_and_skipped_starts(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "summary.json").write_text('[{"failed":1,"unsent":8}]')
            (root / "ledger-check.json").write_text('{"confirmed":14,"rejected_but_committed":0}')
            evidence = failed_run(root)
        self.assertEqual(evidence["profiles"][0], dict(failed=1, unsent=8))
        self.assertEqual(evidence["ledger"]["confirmed"], 14)

    def test_zero_hits_cannot_qualify_an_overlap_run(self):
        step = dict(label="01-mixed", rate=100, read=self.read_metrics(), write={"planned": 0})
        control = dict(row(), profiles=[step])
        candidate = deepcopy(control)
        candidate["optimizations"] = ["ready_read_overlap", "overlap_commit_hint"]
        counts = dict(timed_rounds=0, early_hints=0)
        candidate["profiles"][0]["ready"] = {"overlap": counts}
        self.assertFalse(paired_gate([(control, candidate)])["passed"])
        counts["timed_rounds"] = 2
        self.assertFalse(paired_gate([(control, candidate)])["passed"])
        counts["early_hints"] = 1
        self.assertTrue(paired_gate([(control, candidate)])["passed"])

    def test_trace_distinguishes_an_observed_head_from_an_actual_early_read(self):
        with TemporaryDirectory() as directory:
            log = Path(directory) / "node-1.log"
            events = [
                'progress decision reason="eligible" carry=true',
                'read opportunity head="point" point_id=11 queued=false remaining_us=20',
                'point admitted point_id=11 early=false group=2 round=3',
                'proof response group=3 round=3 transport_us=1',
                'proof response group=2 round=3 transport_us=8',
                'point admitted point_id=22 early=true',
                'point ordered point_id=22 proof_us=15 after_proof_us=1',
                'point ordered point_id=11 proof_us=10 after_proof_us=30 queue=true bound=false',
                'point admitted point_id=33 early=true',
            ]
            prefix = "native_perf: point admitted point_id=99 early=true\n"
            log.write_text(prefix + "".join("native_perf: " + evt + "\n" for evt in events))
            end = log.stat().st_size
            with log.open("a") as out:
                print("native_perf: point ordered point_id=33 proof_us=900 after_proof_us=9", file=out)
            trace = point_coverage({log: len(prefix)}, {log: end})
        self.assertEqual(trace["all"], dict(points=2, early=1, observed_heads={"during_sync": 1}))
        self.assertEqual(trace["slowest_pct"]["early"], 0)
        self.assertEqual(trace["unmatched_admissions"], 1)
        self.assertEqual(trace["eligible_with_carry"], 1)
        self.assertEqual(trace["ordering_p99_us"], dict(observed=40, heads=32, uncontended_heads=40))

    def test_raft_costs_use_per_replica_deltas_only_for_stable_roles(self):
        def sample(at, leader):
            nodes = []
            for peer in (1, 2, 3):
                counters = dict(
                    read_requests=at * 6, read_rounds=at * 2, barrier_us=at * 8,
                    progress_sync_us=at * peer * 10000, peak_read_batch=20,
                )
                stats = dict(points=at * 10, early_points=at * 3, early_rounds=at * 2,
                             timed_rounds=at, overlap_us=at * 40)
                group = dict(
                    group=2, peer=peer, leader=leader, term=1, config_index=peer * 4, voters=[1, 2, 3],
                    outgoing=[], learners=[], fault=None, counters=counters, overlap=stats,
                )
                nodes.append(dict(node=peer, instance=str(peer), groups=[dict(group, group=1), group]))
            return dict(at=at, nodes=nodes)

        before, after = sample(5, 2), sample(7, 2)
        after["nodes"].reverse()
        results = ready_costs([before, after], 1)
        self.assertEqual(results["leader"]["progress_sync_us"], 40000)
        self.assertEqual(results["leader"]["progress_window_pct"], 2)
        self.assertEqual(results["leader"]["read_batch"], 3)
        self.assertNotIn("peak_read_batch", results["leader"])
        self.assertEqual(results["follower"]["progress_sync_us"], 80000)
        self.assertEqual(results["overlap"]["early_points"], 6)
        self.assertEqual(results["overlap"]["early_pct"], 30)
        self.assertEqual(results["overlap"]["overlap_us_per_round"], 40)
        self.assertIn("unavailable", ready_costs([before, sample(6, 3), after], 1))
        after["nodes"][1]["groups"][1]["overlap"]["points"] = 0
        self.assertIn("unavailable", ready_costs([before, after], 1))

    def test_profile_does_not_pair_across_threads_or_benchmark_windows(self):
        lines = [
            "data-raft 8 [001] 1.800: syscalls:sys_enter_fdatasync: fd: 5",
            "data-raft 8 [002] 2.100: syscalls:sys_exit_fdatasync: 0x0",
            "data-raft 7 [001] 2.101: syscalls:sys_enter_fdatasync: fd: 6",
            "data-raft 8 [002] 2.102: syscalls:sys_enter_fsync: fd: 5",
            "data-raft 7 [002] 2.104: syscalls:sys_exit_fdatasync: 0x0",
            "data-raft 8 [001] 2.110: syscalls:sys_exit_fsync: -1",
            "meta-raft 4 2.120: 300 cpu-clock:",
            "\t1 hyper::client",
            "\t2 hyper::client",
            "\t3 simpledb_consensus::transport::Network",
            "data-raft 7 2.180: 300 cpu-clock:",
            "\t1 __arm64_sys_fdatasync",
            "data-raft 7 3.110: 300 cpu-clock:",
            "\t2 hyper::client",
        ]
        report = profile(lines, dict(label="mixed", start=2, last=3))
        self.assertEqual(report["unmatched"], 1)
        self.assertEqual(report["sync_errors"], 1)
        self.assertEqual(report["sync"]["data-raft"]["total_ms"], 3)
        self.assertEqual(report["samples"], 2)
        self.assertEqual(report["inclusive_cpu_pct"]["http_or_tcp"], 50)
        self.assertEqual(report["inclusive_cpu_pct"]["raft_transport"], 50)

    def test_split_cannot_hide_missed_offer_or_borrow_a_writer(self):
        settings = dict(
            ordinal=0, seed=0, rows=10, nodes=3, clients=2, read_clients=1, windows="split:0:1", read_rate=2
        )
        stage = dict(
            label="00-split",
            start=1,
            read=dict(planned=2, attempted=1),
            write=dict(planned=0, attempted=0),
            split=dict(read_clients=1, write_clients=1, read_rate=2, write_rate=0),
        )
        event = json.dumps(dict(label="00-split", id=0, op="read", due=1, keys=[0], target=1))
        with TemporaryDirectory() as tmp:
            out = Path(tmp)
            (out / "client-0.jsonl").write_text(event)
            (out / "client-1.jsonl").write_text("")
            (out / "summary.json").write_text(json.dumps([stage]))
            split_evidence(out, dict(settings=settings))
            stage["read"]["planned"] = 1
            (out / "summary.json").write_text(json.dumps([stage]))
            with self.assertRaises(ValueError):
                split_evidence(out, dict(settings=settings))
            stage["read"]["planned"] = 2
            (out / "summary.json").write_text(json.dumps([stage]))
            (out / "client-0.jsonl").write_text("")
            (out / "client-1.jsonl").write_text(event)
            with self.assertRaises(ValueError):
                split_evidence(out, dict(settings=settings))

    def test_read_deadline_denominator_includes_missed_starts(self):
        events = [
            dict(op="read", state="ok", due=1, sent=1.2, end=1.21),
            dict(op="read", state="ok", due=2, sent=2, end=2.01),
            dict(op="write", state="unknown", due=2, sent=2.1, end=2.5),
        ]
        stats = operation_stats(events, planned_writes=2, total=6, elapsed=2)
        self.assertEqual(stats["read"]["timely_pct"], 25)
        self.assertEqual(stats["read"]["unsent"], 2)
        self.assertEqual(stats["read"]["scheduled"]["p99"], 210)
        self.assertEqual(stats["read"]["latency"]["p99"], 10)
        self.assertEqual(stats["write"]["unknown"], 1)
        self.assertEqual(stats["write"]["unsent"], 1)

    def test_write_gap_crossing_and_midpoint(self):
        placement = {"layout": {"bench_log": [1, 2]}, "edges": {"bench_log": [10, 20]}}
        writes = [
            dict(op="write", sent=0, end=0.22, keys=[11]),
            dict(op="write", sent=0, end=0.01, keys=[1]),
            dict(op="write", sent=0.08, end=0.21, keys=[1]),
        ]
        stalls = write_stalls(writes, placement)
        self.assertEqual(stalls["count"], 1)
        self.assertEqual(stalls["all_streams_busy"], 1)
        self.assertEqual(stalls["slow_writes"], 2)
        self.assertEqual(stalls["slow_across_gap"], 1)

    def test_archive_positions_are_not_additive(self):
        def snapshot(index):
            archive = dict(
                staged_blocks=index,
                staged_through={"1": index},
                shadow_sequence=index,
                shadow_groups={"1": {"uploaded": index}},
            )
            return dict(nodes=[dict(groups=[], archive=archive)])

        self.assertEqual(costs(snapshot(3), snapshot(5))["archive"], {"staged_blocks": 2})

    def test_faster_suite_cannot_hide_slower_query(self):
        old = dict(row(), scenario="sf1", sf1=dict(seconds=22, ms=[1000] * 22))
        new = dict(row(), scenario="sf1", sf1=dict(seconds=20, ms=[1100] + [900] * 21))
        verdict = paired_gate([(old, new)])
        self.assertFalse(verdict["passed"])
        self.assertFalse(verdict["checks"]["Q01.ms"]["passed"])
        self.assertTrue(verdict["checks"]["sf1.seconds"]["passed"])

    def read_metrics(self):
        return dict(
            planned=100,
            success=100,
            qps=100,
            unsent=0,
            timely_pct=100,
            p50=1,
            p95=2,
            p99=3,
            scheduled_p50=1,
            scheduled_p95=2,
            scheduled_p99=3,
        )

    def test_fixed_read_budget_blocks_faster_writes(self):
        step = dict(
            label="00-split",
            rate=110,
            split=dict(write_rate=10),
            unsent=0,
            read=self.read_metrics(),
            write=dict(planned=10, success=10, qps=10, p99=1, unsent=0, timely_pct=100),
            drain_s=0.1,
            debt_samples=[0, 1, 0],
            growing_debt=False,
        )
        old = dict(row(), scenario="split", profiles=[step])
        new = deepcopy(old)
        self.assertEqual(paired_gate([(old, new)])["max_qualified_write_qps"], 10)
        new["profiles"][0]["read"]["scheduled_p95"] = 3
        verdict = paired_gate([(old, new)])
        self.assertFalse(verdict["passed"])
        self.assertIsNone(verdict["max_qualified_write_qps"])

    def test_queries_outside_mixed_window_do_not_qualify(self):
        overlap = dict(
            read=self.read_metrics(),
            write=dict(planned=10, unsent=0),
            by_query={str(i): 1 for i in range(1, 23)},
        )
        control = dict(row(), scenario="overlap", overlap=overlap)
        candidate = deepcopy(control)
        self.assertTrue(paired_gate([(control, candidate)])["passed"])
        del candidate["overlap"]["by_query"]["22"]
        self.assertFalse(paired_gate([(control, candidate)])["passed"])


if __name__ == "__main__":
    unittest.main()
