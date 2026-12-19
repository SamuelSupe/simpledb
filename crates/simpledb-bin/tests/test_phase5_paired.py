"""Regression checks for the native matched performance gates."""

import unittest
from copy import deepcopy

from native_bench import costs, operation_stats, write_stalls
from phase5_summary import paired_gate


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
            return dict(
                nodes=[dict(groups=[], archive=dict(staged_blocks=index, staged_through={"1": index}))]
            )

        self.assertEqual(costs(snapshot(3), snapshot(5))["archive"], {"staged_blocks": 2})

    def test_faster_suite_cannot_hide_slower_query(self):
        old = dict(row(), scenario="sf1", sf1=dict(seconds=22, ms=[1000] * 22))
        new = dict(row(), scenario="sf1", sf1=dict(seconds=20, ms=[1100] + [900] * 21))
        verdict = paired_gate([(old, new)])
        self.assertFalse(verdict["passed"])
        self.assertFalse(verdict["checks"]["Q01.ms"]["passed"])
        self.assertTrue(verdict["checks"]["sf1.seconds"]["passed"])

    def test_fixed_read_budget_blocks_faster_writes(self):
        read = dict(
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
        step = dict(
            label="00-split",
            rate=110,
            split=dict(write_rate=10),
            unsent=0,
            read=read,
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


if __name__ == "__main__":
    unittest.main()
