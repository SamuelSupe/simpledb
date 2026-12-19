"""Matched native read gates and write throughput on stopped phase5_compare images.

The control is the original native binary, or the same binary with switches off.
Optionally include the previous build in each round to measure both incremental
and cumulative changes. A partial matrix reports diagnostics only. This command
does not replace the independent Balanced/Strict acceptance, fault and recovery suites.
"""

import argparse
import fcntl
import hashlib
import json
import math
import os
import shutil
from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace

from native_bench import parse_profiles, statement
from phase5_compare import clone, execute
from phase5_matrix import SHORT, lines
from phase5_summary import collect, paired_gate, read, require

SCENARIOS = ("oltp", "split", "sf1", "overlap")


def split_evidence(directory, row):
    """Recreate each lane's slot IDs from observed times, including skipped starts."""
    profiles = read(directory, "summary.json")
    cfg = row["settings"]
    schedule = SimpleNamespace(**cfg)
    readers, writers = cfg["read_clients"], cfg["clients"] - cfg["read_clients"]
    lanes = {}
    for step, (profile, plan) in enumerate(zip(profiles, parse_profiles(cfg["windows"]), strict=True)):
        kind, write_rate, seconds = plan
        label = f"{step:02}-split"
        base = cfg["ordinal"] * 10_000_000 + step * 1_000_000
        require(
            kind == "split"
            and profile["label"] == label
            and profile["split"]
            == dict(
                read_clients=readers, write_clients=writers, read_rate=cfg["read_rate"], write_rate=write_rate
            ),
            directory,
            "unexpected split pressure",
        )
        for op, rate in (("read", cfg["read_rate"]), ("write", write_rate)):
            expected = math.ceil(float(seconds) * rate)
            require(expected == profile[op]["planned"], directory, label, op, "incomplete offer")
            lanes[label, op] = (base, profile["start"], rate, bytearray(expected), profile[op])
            base += expected
    for worker in range(cfg["clients"]):
        op, lane, width = (
            ("read", worker, readers) if worker < readers else ("write", worker - readers, writers)
        )
        for event in lines(directory / f"client-{worker}.jsonl"):
            label = event["label"]
            base, start, rate, emitted, _ = lanes[label, op]
            slot = event["id"] - base
            require(event["op"] == op and slot % width == lane, directory, label, "wrong worker")
            require(0 <= slot < len(emitted) and not emitted[slot], directory, label, op, "invalid slot")
            require(rate and abs(event["due"] - start - slot / rate) < 1e-6, directory, label, op, "bad due")
            emitted[slot] = 1
            logical = slot if op == "read" else event["id"]
            _, keys, _ = statement(logical, op, schedule)
            ingress = 1 + (logical * 17 + logical // cfg["clients"] + cfg["seed"]) % cfg["nodes"]
            require(event["keys"] == keys and event["target"] == ingress, directory, op, "changed trace")
    for name, (_, _, _, seen, observed) in lanes.items():
        require(sum(seen) == observed["attempted"], directory, name, "incomplete trace")


def check_idle():
    prefix = os.environ["SIMPLEDB_TEST_CGROUP"]
    for i in range(1, 4):
        group = Path(prefix + str(i))
        require(not (group / "cgroup.procs").read_text().strip(), "busy cgroup", group)


def failed_run(directory):
    # The workload driver reconciles the ledger before reporting request
    # failures. Preserve those outcomes even though the pair is incomplete.
    evidence = {"name": directory.name}
    for key, filename in (("profiles", "summary.json"), ("ledger", "ledger-check.json")):
        path = directory / filename
        if path.exists():
            try:
                evidence[key] = json.loads(path.read_text())
            except (OSError, ValueError):
                evidence.setdefault("unreadable", []).append(filename)
    return evidence


def run_one(args, kind, scenario, label, variant):
    binary, switches, sha = variant
    check_idle()
    volume = args.output / ("volume-" + label)
    target = args.output / label
    workload = "oltp" if scenario == "split" else scenario
    clone(args.base / f"{workload}-{kind}", volume, kind)
    extra = ["--clients", str(args.clients), "--cross-every", str(args.cross_every)]
    if args.trace:
        extra.append("--trace")
    if args.receipts and scenario != "sf1":
        extra.append("--receipts")
    if scenario == "split":
        windows = ",".join(f"split:{r}:{args.step_seconds}" for r in args.write_rates)
        extra.extend(["--read-rate", str(args.read_rate), "--read-clients", str(args.read_clients)])
    else:
        windows = args.windows
    extra.extend(["--windows", windows])
    execute(args, kind, workload, volume, target, binary=binary, switches=switches, extra=extra)
    check_idle()
    row = collect(target)
    require(row["server_sha256"] == sha and row["kind"] == kind, label, "unexpected binary or mode")
    require(row["optimizations"] == sorted(filter(None, switches.split(","))), label, "different switches")
    if scenario == "oltp" and windows == SHORT:
        row["warmups"] = ["00-read", "01-write"]
    if scenario == "split":
        require(
            row["settings"]["windows"] == windows
            and row["settings"]["read_rate"] == args.read_rate
            and row["settings"]["read_clients"] == args.read_clients,
            label,
            "changed split plan",
        )
        split_evidence(target, row)
        row["scenario"] = scenario
    if (target / "point_trace.json").exists():
        row["point_trace"] = read(target, "point_trace.json")
    if args.discard_volumes:
        # Both names were created by clone() inside this invocation's new,
        # exclusive directory. Never remove source images or failed runs.
        if args.trace:
            for log in volume.glob("node-*.log"):
                log.rename(target / log.name)
        for candidate in [volume, volume.with_name(volume.name + "-s3")]:
            shutil.rmtree(candidate)
    return row


def run(args):
    variants = {}
    for name, binary, flags in [
        ("control", args.control, args.control_flags),
        ("candidate", args.native, args.flags),
        ("previous", args.previous, args.previous_flags),
    ]:
        if binary is None:
            continue
        # Tracing must have the same cost and visibility on both sides.
        # The client header alone does not turn on Driver events.
        if args.trace and "trace" not in flags.split(","):
            flags = (flags + ",trace").lstrip(",")
        with binary.open("rb") as file:
            sha = hashlib.file_digest(file, "sha256").hexdigest()
        variants[name] = (binary.resolve(strict=True), flags, sha)
    args.output.mkdir(mode=0o700)
    pairs = defaultdict(list)
    result = {"runs": [], "comparisons": {}, "passed": False}
    full = (
        args.rounds >= 3
        and set(args.scenarios) == set(SCENARIOS)
        and args.windows == SHORT
        and args.clients == 16
        and not args.trace
        and not args.cross_every
        and len(args.write_rates) >= 2
        and args.step_seconds >= 15
    )
    # A full gate also checks every generated receipt via /v1/tx/status
    # after the cold restart. This is deliberately outside the timed windows.
    args.receipts = args.receipts or full
    result["receipt_lookup"] = args.receipts
    result["diagnostic_only"] = not full
    path = args.output / "results.json"

    def checkpoint():
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
        temp.replace(path)

    for kind in args.modes:
        for scenario in args.scenarios:
            for i in range(args.rounds):
                order = list(variants)
                if len(order) == 2 and i % 2:
                    order.reverse()
                elif len(order) == 3:
                    shift = i % 3
                    order = order[shift:] + order[:shift]
                batch = {}
                for name in order:
                    label = f"{scenario}-{kind}-{i + 1}-{name}"
                    try:
                        row = run_one(args, kind, scenario, label, variants[name])
                    except Exception as exc:
                        result.update(failed=label, error=type(exc).__name__, passed=False)
                        result["incomplete"] = failed_run(args.output / label)
                        checkpoint()
                        raise
                    result["runs"].append(row)
                    batch[name] = row
                    checkpoint()
                for name in variants:
                    if name == "candidate":
                        continue
                    key = f"{kind}.{scenario}.vs_{name}"
                    pairs[key].append((batch[name], batch["candidate"]))
                    verdict = paired_gate(pairs[key])
                    result["comparisons"][key] = verdict
                    checkpoint()
                    print(key, i + 1, "blockers", len(verdict["blocked_by"]), flush=True)
    result["passed"] = full and all(x["passed"] for x in result["comparisons"].values())
    checkpoint()
    print("Native paired results", path, "diagnostic only" if not full else result["passed"])
    return 2 if full and not result["passed"] else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("base", "control", "native", "minio", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--flags", required=True, help="comma-separated candidate optimizations")
    parser.add_argument("--previous", type=Path, help="optional previous build to include in each round")
    parser.add_argument("--previous-flags", default="")
    parser.add_argument("--control-flags", default="")
    parser.add_argument("--modes", default="B,C", help="B for Balanced, C for Strict, or B,C")
    parser.add_argument("--scenarios", default=",".join(SCENARIOS))
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--windows", default=SHORT, help="oltp profiles")
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--read-clients", type=int, help="split read clients, default half the total")
    parser.add_argument("--read-rate", type=int, default=500)
    parser.add_argument("--write-rates", default="100,300,600,900", help="ascending split writes/s")
    parser.add_argument("--step-seconds", type=float, default=15)
    parser.add_argument("--cross-every", type=int, default=0)
    parser.add_argument("--receipts", action="store_true", help="also check each cold receipt on short runs")
    parser.add_argument("--trace", action="store_true", help="collect diagnostic traces on all variants")
    parser.add_argument(
        "--discard-volumes", action="store_true", help="remove successful working clones only"
    )
    args = parser.parse_args()
    args.read_clients = args.clients // 2 if args.read_clients is None else args.read_clients
    args.modes = args.modes.split(",")
    args.scenarios = args.scenarios.split(",")
    args.write_rates = [int(x) for x in args.write_rates.split(",")]
    for choices, allowed in [(args.modes, ("B", "C")), (args.scenarios, SCENARIOS)]:
        if len(choices) != len(set(choices)) or not set(choices) <= set(allowed):
            parser.error(f"use a distinct subset of {allowed}")
    if args.rounds < 1 or args.clients < 1 or args.cross_every < 0:
        parser.error("invalid clients, cross-every or rounds")
    if "split" in args.scenarios and not (
        0 < args.read_clients < args.clients
        and args.read_rate > 0
        and args.step_seconds > 0
        and min(args.write_rates) >= 0
        and len(args.write_rates) <= 10
        and args.write_rates == sorted(set(args.write_rates))
    ):
        parser.error("invalid read/write staircase")
    if args.previous_flags and not args.previous:
        parser.error("previous flags require --previous")
    for key in ("control_flags", "flags", "previous_flags"):
        names = [s.strip() for s in getattr(args, key).split(",") if s.strip()]
        if len(set(names)) != len(names):
            parser.error(f"duplicate optimization in {key}")
        if "guarded" in names and "conditional" not in names:
            parser.error("guarded requires conditional")
        if "double" in names and "prepare" not in names:
            parser.error("double requires prepare")
        if "point_queue" in names and "point" not in names:
            parser.error("point_queue requires point")
        if "ready_read_overlap" in names and not {"ready", "point"}.issubset(names):
            parser.error("ready_read_overlap requires ready and point")
        if "overlap_commit_hint" in names and "ready_read_overlap" not in names:
            parser.error("overlap_commit_hint requires ready_read_overlap")
        if "trace" in names:
            args.trace = True
        setattr(args, key, ",".join(names))
    args.minio = args.minio.resolve(strict=True)
    with (args.base / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
