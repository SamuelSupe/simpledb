"""Validate and reduce a set of phase5_matrix.py outputs without cluster secrets.

Input directories in chronological order. With --gate, supply complete triples
per scenario (A/B/C, B/C/A, C/A/B), including their warmups. The JSON includes
all samples and the regression decision. A failed budget is exit status 2.
"""

import argparse
import hashlib
import json
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from itertools import pairwise
from pathlib import Path
from statistics import median

MODES = {"managed": "A", "balanced": "B", "strict": "C"}
TYPES = ("oltp", "sf1", "overlap")
GIB = 1 << 30


def require(value, *reason):
    if not value:
        raise ValueError(reason)


def read(d, filename):
    return json.loads((d / filename).read_text())


def records(d, filename):
    with (d / filename).open() as f:
        for line in f:
            yield json.loads(line)


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def resources(d, args):
    doc = read(d, "budget.json")
    require(doc["before"] == doc["after"], d, "limits changed or OOM")
    keys = list(doc["before"])
    names = [k for k in keys if k.startswith("server-")]
    require(len(names) == args["nodes"], d, "incorrect number of servers")
    for name in names:
        b = doc["before"][name]
        amount, period = map(int, b["cpu"].split())
        require(amount == 4 * period and int(b["memory"]) == 6 * GIB, d, name, b)
    require(len({doc["before"][name]["path"] for name in names}) == len(names), d, "shared CPU budget")
    require(
        "s3" in keys
        and sum(k.startswith("etcd-") for k in keys) == (3 if args["mode"] == "managed" else 0),
        d,
        "missing process monitoring",
    )
    rows = list(records(d, "resources.jsonl"))
    require(
        len(rows) >= 2 and all(r["processes"].keys() == doc["before"].keys() for r in rows),
        d,
        "incomplete process samples",
    )
    require(all(x["at"] < y["at"] for x, y in pairwise(rows)), d, "out of order samples")
    return doc["server_sha256"], rows


def utilization(rows):
    keys = list(rows[0]["processes"])
    names = [k for k in keys if k.startswith("server-")]
    seconds = rows[-1]["at"] - rows[0]["at"]
    output = {"sample_seconds": round(seconds, 4)}
    for group in ["all", "server", "s3", "etcd", *names]:
        subset = [k for k in keys if group == "all" or k == group or k.startswith(group + "-")]
        if subset:

            def total(row, metric, subset=subset):
                return sum(row["processes"][k][metric] for k in subset)

            output[group] = {
                "avg_cores": round((total(rows[-1], "cpu") - total(rows[0], "cpu")) / seconds, 3),
                "peak_rss_mib": round(max(total(r, "rss") for r in rows) / (1 << 20), 1),
            }
    if "system" in rows[0]:
        vm = rows[-1]["system"]
        rates = {key: (vm[key] - value) / seconds for key, value in rows[0]["system"].items()}
        output["vm"] = {
            "busy_cores": round(rates["busy_s"], 3),
            "io_wait_cores": round(rates["iowait_s"], 3),
            "other_cores_including_client": round(rates["busy_s"] - output["all"]["avg_cores"], 3),
        }
        if "busy_ms" in rates:
            output["vm"].update(
                read_mib_s=round(rates["read_bytes"] / (1 << 20), 2),
                write_mib_s=round(rates["write_bytes"] / (1 << 20), 2),
                device_busy_pct=round(rates["busy_ms"] / 10, 2),
            )
        if "discard_ms" in rates:
            output["vm"].update(
                discard_mib_s=round(rates["discard_bytes"] / (1 << 20), 2),
                discard_ms_s=round(rates["discard_ms"], 2),
            )
        if "flush_ms" in rates:
            output["vm"].update(flushes_s=round(rates["flushes"], 2), flush_ms_s=round(rates["flush_ms"], 2))
    return output


def windows(d, samples):
    # Include the two samples adjacent to the active interval, excluding
    # startup and post-test drain. Very short probes can span only one tick.
    times = [r["at"] for r in samples]
    profiles = []
    for raw in read(d, "summary.json"):
        values = profile(raw)
        first = max(0, bisect_right(times, raw["start"]) - 1)
        last = min(len(times) - 1, bisect_left(times, raw["last"]))
        if first < last:
            span = samples[first : last + 1]
            values["resources"] = utilization(span)
            values["resources"]["covered_seconds"] = round(
                max(0, min(raw["last"], span[-1]["at"]) - max(raw["start"], span[0]["at"])), 4
            )
        profiles.append(values)
    return profiles


def sf1(d, args):
    audit = read(d, "audit-buckets.json")
    require(audit == read(d, "final-buckets.json"), d, "SF1 inputs changed")
    streams = audit["per_stream"]
    require(
        len(streams) == args["groups"]
        and min(streams.values()) > 0
        and sum(streams.values()) == 8661245
        and len(audit["tables"]) == 8,
        d,
        "incomplete SF1 distribution",
    )
    runs = list(records(d, "runs.jsonl"))
    require(
        [r["n"] for r in runs] == list(range(1, 23))
        and all(r["status"] == "ok" and r["rows"] == r["expected"] for r in runs),
        d,
        "query failed",
    )
    metadata = read(d, "metadata.json")
    indexes = set()
    estimates = {}
    for name, data in metadata.items():
        indexes.add(digest({t: [r[4] for r in data[t]["indexes"]] for t in audit["tables"]}))
        estimates[name] = {row[0]: row[2:4] for row in data["status"] if row[0] in audit["tables"]}
    require(len(indexes) == 1, d, "different primary keys")
    return {
        "bucket_digest": digest(audit),
        "per_stream": audit["per_stream"],
        "index_digest": indexes.pop(),
        "table_estimates": estimates,
        "ms": [round(r["ms"], 3) for r in runs],
        "seconds": round(sum(r["ms"] for r in runs) / 1000, 6),
    }


def profile(row):
    require(
        row["success"] + row["failed"] == row["attempted"] == row["planned"] - row["unsent"],
        "accounting",
        row.get("label"),
    )
    result = {
        k: row[k]
        for k in (
            "label",
            "seconds",
            "qps",
            "planned",
            "attempted",
            "success",
            "failed",
            "unknown",
            "unsent",
            "timely_pct",
            "drain_s",
            "rate",
            "cross",
            "streams",
            "split",
            "write_stalls",
            "by_query",
        )
        if k in row
    }
    for k in ["read", "write"]:
        op = row[k]
        if "planned" in op:
            require(
                op["success"] + op["failed"] == op["attempted"] == op["planned"] - op["unsent"],
                "operation accounting",
                row.get("label"),
                k,
            )
        result[k] = {name: v for name, v in op.items() if name not in ("latency", "scheduled")}
        for p in ("p50", "p95", "p99"):
            result[k][p] = op["latency"].get(p)
            result[k]["scheduled_" + p] = op["scheduled"].get(p)
    if "planned" in result["read"]:
        for k in ("planned", "unsent", "attempted", "success", "failed", "unknown"):
            require(result["read"][k] + result["write"][k] == row[k], "operation total", row.get("label"), k)
    if costs := row.get("costs"):
        result["costs"] = {k: v for k, v in costs.items() if k != "replicas" and v}
    return result


def ledger(d, args):
    place = read(d, "placement.json")
    count = place["seeded_rows"]
    require(
        len(count) == args["groups"] and min(count.values()) > 0 and sum(count.values()) == args["rows"],
        d,
        "wrong seed",
    )
    restart = read(d, "restart.json")
    ledger = restart["checked"]
    require(ledger == read(d, "ledger-check.json"), d, "cold reconciliation mismatch")
    require(
        not any(ledger[k] for k in ("missing", "unexpected", "partial", "rejected_but_committed")),
        d,
        "ledger mismatch",
    )
    return {
        "placement": digest(place),
        "rows": count,
        "cold_seconds": round(restart["ready_seconds"], 3),
        **{k: v for k, v in ledger.items() if k != "examples"},
    }


def ready_costs(samples, expected_groups):
    """Attribute D deltas only with a stable replica identity, term and configuration."""
    if len(samples) < 2:
        return {"unavailable": "missing sample boundary"}
    layout = None
    previous = {}
    roles = {"leader": Counter(), "follower": Counter()}
    overlap = Counter()
    for sample in samples:
        current = {}
        voters = {}
        if not all(sample["nodes"]):
            return {"unavailable": "missing node sample"}
        for node in sample["nodes"]:
            for g in node["groups"]:
                group, peer = g["group"], g["peer"]
                if group == 1:
                    continue
                key = (group, peer)
                state = (g["leader"], g["term"], tuple(sorted(g["voters"])))
                if (
                    key in current
                    or len(set(g["voters"])) != 3
                    or g["leader"] not in g["voters"]
                    or g["fault"] or g["outgoing"] or g["learners"]
                    or state != voters.setdefault(group, state)
                ):
                    return {"unavailable": "inconsistent data group"}
                # Startup initializes config_index from the replica's own
                # checkpoint. It must be stable per peer, not equal across peers.
                current[key] = (node["node"], node["instance"], g["config_index"], state)
                now = {k: v for k, v in g["counters"].items() if not k.startswith("peak_")}
                extra = g.get("overlap", {})
                if key in previous:
                    old, prior = previous[key]
                    if (
                        old.keys() != now.keys() or prior.keys() != extra.keys()
                        or any(now[k] < v for k, v in old.items())
                        or any(extra[k] < v for k, v in prior.items())
                    ):
                        return {"unavailable": "reset replica counters"}
                    leader = peer == g["leader"]
                    roles["leader" if leader else "follower"].update({k: v - old[k] for k, v in now.items()})
                    if leader:
                        overlap.update({k: v - prior[k] for k, v in extra.items()})
                previous[key] = (now, extra)
        if (
            len(voters) != expected_groups
            or set(current) != {(g, p) for g, state in voters.items() for p in state[2]}
            or (layout is not None and current != layout)
        ):
            return {"unavailable": "changed or incomplete replica layout"}
        layout = current
    duration_us = (samples[-1]["at"] - samples[0]["at"]) * 1e6
    if duration_us <= 0:
        return {"unavailable": "invalid sample window"}
    for role, data in roles.items():
        count = expected_groups if role == "leader" else len(layout) - expected_groups
        data["progress_window_pct"] = round(100 * data["progress_sync_us"] / (duration_us * count), 3)
        if data["read_rounds"]:
            data["read_batch"] = round(data["read_requests"] / data["read_rounds"], 3)
            data["proof_us_per_round"] = round(data["barrier_us"] / data["read_rounds"], 2)
        if data["read_requests"]:
            data["queue_us_per_read"] = round(data["read_queue_us"] / data["read_requests"], 2)
    if overlap["points"]:
        overlap["early_pct"] = round(100 * overlap["early_points"] / overlap["points"], 3)
    if overlap["timed_rounds"]:
        overlap["overlap_us_per_round"] = round(overlap["overlap_us"] / overlap["timed_rounds"], 2)
    return {**roles, "overlap": overlap or None}


def observations(d, args, profiles):
    """Use before/after counter deltas. Never add cumulative per-group peaks."""
    series = list(records(d, "metrics.jsonl"))
    a = next(i for i, r in enumerate(series) if r["label"].endswith("-before") or r["label"] == "q-start")
    rows = [r for r in series[a:] if r["label"] != "cold"]
    topology = defaultdict(list)
    peaks = defaultdict(Counter)
    snapshots = {}
    debt = defaultdict(list)
    for sample in rows:
        actual = {}
        high = Counter()
        pipeline = Counter()
        if "health" in sample:
            for n in sample["health"]:
                if not n:
                    continue
                for name, g in n["shards"].items():
                    if g["role"] == "primary":
                        actual[name] = (n["node_id"], g["ha_term"])
            for name, lines in sample["wal"].items():
                for line in lines:
                    key, val = line.split()
                    key = key.split("{")[0].removeprefix("simpledb_wal_")
                    value = int(float(val))
                    if key in (
                        "pending_bytes",
                        "pending_transactions",
                        "archive_remaining",
                        "pending_snapshot_batches",
                        "pending_snapshot_oldest_ms",
                    ):
                        high[key] += value
                        peaks[name][key] = max(value, peaks[name][key])
                    elif key.endswith("_total"):
                        pipeline[key] += value
        else:
            for n in sample["nodes"]:
                if not n:
                    continue
                # Replies are counted by the node-wide transport, once per
                # node even when the same process leads several groups.
                pipeline["read_replies"] += n.get("read_replies", 0)
                for g in n["groups"]:
                    group = str(g["group"])
                    if extra := g.get("overlap"):
                        flags = n["optimizations"]
                        active = group != "1" and args["mode"] == "balanced" and flags["ready_read_overlap"]
                        require(active or not extra["early_rounds"], d, "unexpected early proof", group)
                        require(
                            (active and flags["overlap_commit_hint"]) or not extra["early_hints"],
                            d, "unexpected commit hint adjustment", group,
                        )
                    lag = g["committed"] - g["applied"]
                    require(
                        lag >= 0 and g["applied"] <= g["stable"] and not g["fault"],
                        d,
                        "faulted replica",
                        n["node"],
                        g,
                    )
                    peaks[group]["apply_gap"] = max(peaks[group]["apply_gap"], lag)
                    if group in n["pipelines"]:
                        for name, value in n["pipelines"][group].items():
                            if name.startswith("peak_"):
                                peaks[group][name] = max(peaks[group][name], value)
                            else:
                                pipeline[name] += value
                    if g["leader"] != g["peer"]:
                        continue
                    layout = (n["node"], g["term"], g["voters"])
                    require(
                        group not in actual
                        and len(set(g["voters"])) == 3
                        and not g["outgoing"]
                        and not g["learners"],
                        d,
                        "unstable voters",
                        layout,
                    )
                    actual[group] = layout
                    if group == "1":
                        continue
                    s = n["streams"][group]
                    values = {
                        k: s[k] for k in ["debt", "pending_writes", "prewrite_bytes", "staged_ddl_bytes"]
                    }
                    values["unprotected_lsn"] = s["lsn"] - s["protected_lsn"]
                    values["log_and_storage_bytes"] = n["bytes"][group]
                    for key in ("l0", "live_bytes", "memtable_bytes", "retired_bytes"):
                        values[key] = n.get("lsm", {}).get(group, {}).get(key, 0)
                    for key, v in values.items():
                        peaks[group][key] = max(peaks[group][key], v)
                    high.update(values)
        for key, v in actual.items():
            if not topology[key] or topology[key][-1] != v:
                topology[key].append(v)
        if sample["label"] == "final":
            require(
                len(actual) == args["groups"] + (args["mode"] != "managed"),
                d,
                "missing final leader or backlog sample",
            )
        snapshots[sample["label"]] = (pipeline, high)
        if "nodes" in sample and len(actual) == args["groups"] + 1:
            debt[sample["label"]].append(high["debt"] + high["prewrite_bytes"] + high["staged_ddl_bytes"])
    require(len(topology) == args["groups"] + (args["mode"] != "managed"), d, "not all groups observed")
    for r in profiles:
        if args["mode"] != "managed":
            label = r["label"]
            window = [s for s in rows if s["label"] in (label + "-before", label, label + "-after")]
            r["ready"] = ready_costs(window, args["groups"])
        old, _ = snapshots[r["label"] + "-before"]
        new, after = snapshots[r["label"] + "-after"]
        result = new - old
        r["pipeline"] = dict(result)
        r["backlog_at_stop"] = dict(after)
        if "split" in r:
            samples = debt[r["label"]]
            r["debt_samples"] = samples
            # Short resets in the archive pipeline can interrupt a rising
            # backlog. Compare equally sized tails and endpoints.
            span = len(samples) // 3
            r["growing_debt"] = bool(
                span and median(samples[-span:]) > median(samples[:span]) and samples[-1] > samples[0]
            )
    report = {
        "topology": dict(topology),
        "peaks": dict(peaks),
        "changes": sum(len(v) - 1 for v in topology.values()),
        "final": dict(snapshots["final"][1]),
    }
    if args["mode"] != "managed" and args["scenario"] == "sf1":
        query = [s for s in rows if s["label"] in ("q-start", "q-end")]
        report["query_ready"] = ready_costs(query, args["groups"])
    return report


def collect(d):
    args = read(d, "config.json")["args"]
    scenario = args["scenario"]
    require(scenario in TYPES, d, "not a timed run")
    sha, samples = resources(d, args)
    row = {
        "name": d.name,
        "kind": MODES[args["mode"]],
        "scenario": scenario,
        "server_sha256": sha,
        "resources": utilization(samples),
        "drain_s": read(d, "drain.json")["seconds"],
        "settings": {
            key: args[key]
            for key in (
                "nodes",
                "groups",
                "partitions",
                "rows",
                "clients",
                "seed",
                "cross_every",
                "no_idempotency",
                "trace",
                "windows",
                "ordinal",
            )
        },
    }
    if row["kind"] != "A":
        row["baseline"] = [name for name, b in read(d, "baseline.json").items() if b]
        if (d / "optimizations.json").is_file():
            row["optimizations"] = sorted(k for k, v in read(d, "optimizations.json").items() if v)
    if scenario == "oltp" and "split:" in args["windows"]:
        row["settings"].update(read_clients=args["read_clients"], read_rate=args["read_rate"])
    if scenario != "oltp":
        row["sf1"] = sf1(d, args)
    if scenario != "sf1":
        row["profiles"] = windows(d, samples)
        row["ledger"] = ledger(d, args)
    if scenario == "overlap":
        row["overlap"] = profile(read(d, "overlap.json"))
    row.update(observations(d, args, row.get("profiles", [])))
    return row


def read_measures(p):
    """Larger is better only for read throughput and deadline hit rate."""
    r = p["read"]
    require(r["success"] > 0 and r["planned"] > 0, p.get("label"), "read starvation")
    fields = ["qps", "timely_pct", "unsent", "p50", "p95", "p99"]
    fields.extend(["scheduled_p50", "scheduled_p95", "scheduled_p99"])
    return {k: r[k] for k in fields}


def paired_gate(pairs):
    """Compare one workload and mode to its immediate or cumulative control.

    An unserved write cannot be exchanged for a lower observed read latency.
    Always report the individual paired ratios, even for diagnostic short runs.
    """
    changes = defaultdict(list)
    failures = []
    staircase = defaultdict(list)
    valid_layout = True

    def measure(name, left, right, rule):
        require(left is not None and right is not None, name, "missing metric")
        changes[name].append((left, right, rule))

    def compare_reads(name, left, right):
        a, b = read_measures(left), read_measures(right)
        require(a.keys() == b.keys(), name, "unmatched read metrics")
        for k, old in a.items():
            rule = "min" if k in ("qps", "timely_pct") else "max"
            measure(f"{name}.read.{k}", old, b[k], rule)

    for old, new in pairs:
        require(old["kind"] == new["kind"] and old["scenario"] == new["scenario"], "mismatched pair")
        require(old["settings"] == new["settings"], "different profiles")
        for section, key in [("ledger", "placement"), ("sf1", "bucket_digest"), ("sf1", "index_digest")]:
            require(old.get(section, {}).get(key) == new.get(section, {}).get(key), key, "different input")
        for row in (old, new):
            require(row["baseline"] == ["two_phase"], row["name"], "different protocol")
            flags = row.get("optimizations", [])
            if row["kind"] == "B" and row["scenario"] == "oltp" and "ready_read_overlap" in flags:
                mixed = [p.get("ready", {}) for p in row["profiles"] if "mixed" in p["label"]]
                if mixed and any(not r.get("overlap") for r in mixed):
                    failures.append([row["name"], "missing stable mixed-window overlap counters"])
                if mixed and not any(r.get("overlap", {}).get("timed_rounds") for r in mixed):
                    failures.append([row["name"], "no timed early proof in mixed windows"])
                if mixed and "overlap_commit_hint" in flags and not any(
                    r.get("overlap", {}).get("early_hints") for r in mixed
                ):
                    failures.append([row["name"], "no reduced hint in mixed windows"])
            if row["changes"] or any(
                row["final"].get(k)
                for k in ("debt", "pending_writes", "prewrite_bytes", "staged_ddl_bytes", "unprotected_lsn")
            ):
                failures.append([row["name"], "leadership change or incomplete drain"])
                valid_layout = False
            if "ledger" in row:
                require(
                    row["ledger"]["confirmed"] == sum(p["write"]["success"] for p in row["profiles"])
                    and all(not p["failed"] and not p["unknown"] for p in row["profiles"]),
                    row["name"],
                    "unreconciled operations",
                )

        # Compare elected hosts and voting membership, not term numbers.
        def layout(row):
            return {g: (state[0][0], sorted(state[0][2])) for g, state in row["topology"].items()}

        if layout(old) != layout(new):
            failures.append([new["name"], "different leader or voter placement"])
            valid_layout = False
        if "sf1" in old:
            a, b = old["sf1"], new["sf1"]
            measure("sf1.seconds", a["seconds"], b["seconds"], "max")
            for i, (x, y) in enumerate(zip(a["ms"], b["ms"], strict=True), 1):
                measure(f"Q{i:02}.ms", x, y, "max")
        if "overlap" in old:
            compare_reads("overlap_busy", old["overlap"], new["overlap"])
            for row in (old, new):
                covered = {int(q) for q, seconds in row["overlap"]["by_query"].items() if seconds > 0}
                missing = sorted(set(range(1, 23)) - covered)
                if missing:
                    failures.append([row["name"], "queries outside the mixed window", missing])
            for op in ("read", "write"):
                # Different SF1 execution times produce different slot counts.
                def missed(row):
                    p = row["overlap"][op]
                    require(p["planned"], "empty overlap", op)
                    return 100 * p["unsent"] / p["planned"]

                measure(f"overlap_busy.{op}.missed_pct", missed(old), missed(new), "max")
        windows = zip(old.get("profiles", []), new.get("profiles", []), strict=True)
        for a, b in windows:
            label = a["label"]
            require(label == b["label"] and a.get("split") == b.get("split"), "unmatched windows")
            if a["rate"]:
                for op in ("read", "write"):
                    require(a[op]["planned"] == b[op]["planned"], label, op, "unequal offered load")
            if label in old.get("warmups", ()):
                continue
            if a["read"]["planned"] or b["read"]["planned"]:
                compare_reads(label, a, b)
            if a["write"]["planned"] or b["write"]["planned"]:
                for p in (a, b):
                    require(p["write"]["success"] > 0, label, "write starvation")
                for key in ("qps", "p99", "unsent", "timely_pct"):
                    measure(f"{label}.write.{key}", a["write"][key], b["write"][key], "report")
                if a["rate"]:
                    if b["write"]["unsent"] > a["write"]["unsent"]:
                        failures.append([new["name"], label + " more missed write slots"])
                    measure(label + ".drain_s", a["drain_s"], b["drain_s"], "max")
                if not a["rate"]:
                    measure(label + ".write_gain", a["write"]["qps"], b["write"]["qps"], "gain")
            if "split" in a:
                first = old["profiles"][0]
                if a is not first:
                    compare_reads(label + ".reference", first, b)
                staircase[label].append((a, b))
    checks = {}
    for name, values in changes.items():
        require(len(values) == len(pairs), name, "incomplete comparison")
        rule = values[0][2]
        absolute = name.endswith((".unsent", ".timely_pct")) or any(x == 0 for x, _, _ in values)
        deltas = [y - x if absolute else 100 * (y / x - 1) for x, y, _ in values]
        delta = median(deltas)
        mixed = min(deltas) < 0 < max(deltas)
        check = {
            "control": median(x for x, _, _ in values),
            "candidate": median(y for _, y, _ in values),
            "pair_changes": deltas,
            "median_change": delta,
            "unit": "absolute" if absolute else "percent",
            "mixed_direction": mixed,
            "rule": rule,
        }
        if rule != "report":
            passed = {"gain": delta > 0, "min": delta >= 0, "max": delta <= 0}[rule]
            check["passed"] = passed and not mixed
            if not check["passed"]:
                failures.append([name, "mixed direction" if mixed else "budget"])
        checks[name] = check
    capacity = []
    for label, steps in staircase.items():
        if not valid_layout or not steps[0][0]["split"]["write_rate"]:
            continue
        if all(c.get("passed", True) for name, c in checks.items() if name.startswith(label + ".")) and all(
            b["unsent"] == 0
            and len(b["debt_samples"]) >= 3
            and not b["growing_debt"]
            and b["drain_s"] <= a["drain_s"]
            for a, b in steps
        ):
            capacity.append(median(b["write"]["qps"] for _, b in steps))
    if staircase and not capacity:
        failures.append(["split", "no step met read, supply and drain budgets"])
    return {
        "checks": checks,
        "blocked_by": failures,
        "passed": not failures,
        "max_qualified_write_qps": max(capacity, default=None),
    }


def gate(runs):
    """Require matched inputs, compare medians and preserve per-pair directions."""
    index = defaultdict(list)
    for row in runs:
        index[row["scenario"]].append(row)
    for key in ["server_sha256", "index_digest", "bucket_digest", "placement"]:
        if key == "server_sha256":
            for native in (False, True):
                require(
                    len({r[key] for r in runs if (r["kind"] != "A") == native}) == 1,
                    "mixed binaries",
                    native,
                )
        else:
            section = "ledger" if key == "placement" else "sf1"
            require(len({r[section][key] for r in runs if section in r}) == 1, "different inputs", key)
    values = defaultdict(lambda: defaultdict(list))
    rules = {}
    failures = []
    for mode in ("B", "C"):
        require(
            len({tuple(r.get("optimizations", [])) for r in runs if r["kind"] == mode}) <= 1,
            mode,
            "different switches between runs",
        )
    for scenario in TYPES:
        rows = index[scenario]
        require(len(rows) >= 9 and len(rows) % 3 == 0, scenario, "need at least three matched triples")
        require(len({digest(r["settings"]) for r in rows}) == 1, scenario, "different settings")
        for start in range(0, len(rows), 3):
            block = rows[start : start + 3]
            require(
                "".join(r["kind"] for r in block) == ("ABC", "BCA", "CAB")[(start // 3) % 3],
                scenario,
                "run order",
            )
        for row in rows:
            s = row["settings"]
            require(
                s["nodes"] == s["groups"] == s["partitions"] == 3
                and s["rows"] == 1_000_000
                and s["clients"] == 16
                and s["cross_every"] == 0
                and not s["trace"]
                and (s["no_idempotency"] or scenario == "sf1")
                and row.get("baseline", ["two_phase"]) == ["two_phase"],
                row["name"],
                "not a primary comparison",
            )
            if row["changes"] or any(
                row["final"].get(k)
                for k in (
                    "debt",
                    "pending_writes",
                    "prewrite_bytes",
                    "staged_ddl_bytes",
                    "unprotected_lsn",
                    "pending_transactions",
                    "pending_bytes",
                    "archive_remaining",
                )
            ):
                failures.append([row["name"], "leadership or drain"])
            if "ledger" in row:
                require(
                    row["ledger"]["confirmed"] == sum(p["write"]["success"] for p in row["profiles"]),
                    row["name"],
                    "primary comparison needs an isolated cold ledger",
                )
            if any(p["failed"] or p["unknown"] for p in row.get("profiles", [])):
                failures.append([row["name"], "request failure"])

            def record(k, v, test="report", row=row):
                require(v is not None, row["name"], k, "missing metric")
                rules[k] = test
                values[k][row["kind"]].append(v)

            def window(label, p, rule="report", latency=True):
                record(label + ".qps", p["qps"], rule)
                record(
                    label + ".timely",
                    p["timely_pct"],
                    "timely" if label in ("mixed1000", "overlap30", "overlap_busy") else "report",
                )
                for k in ("read", "write"):
                    if p[k]["success"]:
                        record(label + "." + k + "_ms", p[k]["p99"], "latency" if latency else "report")
                        record(label + "." + k + "_scheduled_ms", p[k]["scheduled_p99"])

            if scenario == "sf1":
                record("sf1.seconds", row["sf1"]["seconds"], "sf1")
                for i, ms in enumerate(row["sf1"]["ms"]):
                    record(f"Q{i + 1:02}.ms", ms)
            elif scenario == "oltp":
                # Pin the release workload independently of the CLI's defaults.
                # Short diagnostics belong in un-gated reports only.
                require(
                    s["windows"]
                    == "read:0:4,write:0:3,read:0:12,write:0:12,mixed:0:16,read:4000:8,write:600:8,mixed:1000:15",
                    row["name"],
                    "incorrect window durations",
                )
                ps = row["profiles"]
                require(
                    [(p["label"].split("-")[1], p["rate"]) for p in ps]
                    == [
                        ("read", 0),
                        ("write", 0),
                        ("read", 0),
                        ("write", 0),
                        ("mixed", 0),
                        ("read", 4000),
                        ("write", 600),
                        ("mixed", 1000),
                    ],
                    row["name"],
                    "profile",
                )
                require(
                    [p["planned"] for p in ps[-3:]] == [32_000, 4800, 15_000],
                    row["name"],
                    "incorrect scheduled load",
                )
                for label, p in zip(
                    ["read", "write", "mixed", "read4000", "write600", "mixed1000"], ps[2:], strict=True
                ):
                    window(label, p, "throughput" if p["rate"] == 0 else "report")
            else:
                record("overlap.seconds", row["sf1"]["seconds"])
                p = row["profiles"][0]
                require(p["rate"] == 1000 and p["planned"] == 30000, row["name"], "overlap window")
                window("overlap30", p)
                window("overlap_busy", row["overlap"])
    checks = {}
    for key, measurements in values.items():
        rule = rules[key]
        require(
            set(measurements) == set("ABC") and len({len(v) for v in measurements.values()}) == 1,
            "missing matched observations",
            key,
        )
        med = {k: median(v) for k, v in sorted(measurements.items())}
        delta = key.endswith(".timely")

        def change(a, b, delta=delta):
            return b - a if delta else (b / a - 1) * 100

        pairs = [change(a, b) for a, b in zip(measurements["A"], measurements["B"], strict=True)]
        diff = change(med["A"], med["B"])
        verdict = {
            "medians": med,
            "B_vs_A_pp" if delta else "B_vs_A_pct": round(diff, 3),
            "pair_deltas": [round(p, 3) for p in pairs],
        }
        if rule != "report":
            passed = {
                "sf1": diff <= 5 + 1e-8,
                "latency": diff <= 10 + 1e-8,
                "throughput": diff >= -5 - 1e-8,
                "timely": diff >= -1 - 1e-8,
            }[rule]
            verdict.update(pass_budget=passed, mixed_direction=min(pairs) < 0 < max(pairs))
            if not passed or verdict["mixed_direction"]:
                failures.append([key, "budget" if not passed else "mixed direction"])
        checks[key] = verdict
    return {"checks": checks, "blocked_by": failures, "passed": not failures}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--gate", action="store_true")
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("runs", nargs="+", type=Path)
    args = p.parse_args()
    require(len({d.resolve() for d in args.runs}) == len(args.runs), "reused run")
    data = {"runs": [collect(d) for d in args.runs]}
    if args.gate:
        data["gate"] = gate(data["runs"])
    with args.out.open("x") as f:
        json.dump(data, f, indent=2, sort_keys=True, allow_nan=False)
        print(file=f)
    if args.gate and not data["gate"]["passed"]:
        print("Review regression decisions in", args.out)
        raise SystemExit(2)


if __name__ == "__main__":
    main()
