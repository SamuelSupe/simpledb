"""Attribute Linux perf stacks and sync waits to a native_bench window.

Read perf script output for the server processes only. Use the monotonic
clock on the benchmark host. Stack categories are inclusive and overlap.
"""
import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
import re
import sys

STACKS = {
    "http_or_tcp": re.compile(r"(hyper|reqwest|hyper_util)::|tcp_(send|recv)msg"),
    "raft_transport": re.compile(r"simpledb_consensus::transport::"),
    "raft_engine": re.compile(r"raft_engine::"),
    "sync_syscall": re.compile(r"__\w+_sys_f(data)?sync"),
    "kernel": re.compile(r"\[kernel.kallsyms\]"),
}
HEADER = re.compile(
    r"^\s*(\S+)\s+(?:\d+/)?(\d+)\s+(?:\[\d+\]\s+)?(\d+\.\d+):\s+"
    r"(?:\d+\s+)?(cpu-clock|syscalls:sys_(?:enter|exit)_f(?:data)?sync):"
)


def profile(lines, window):
    stack = None
    counts = Counter()
    pending = {}
    times = defaultdict(list)
    spans = {}
    incomplete = failed = samples = 0
    for line in lines:
        match = HEADER.match(line)
        if not match:
            if stack is not None and line.startswith(("\t", " ")):
                for name, pattern in STACKS.items():
                    if name not in stack and pattern.search(line):
                        stack.add(name)
                        counts[name] += 1
            continue
        stack = None
        comm, tid, stamp, event = match.groups()
        at = float(stamp)
        if not window["start"] <= at <= window["last"]:
            continue
        kind = "cpu" if event == "cpu-clock" else "sync"
        lo, hi = spans.get(kind, (at, at))
        spans[kind] = min(lo, at), max(hi, at)
        if kind == "cpu":
            samples += 1
            stack = set()
            continue
        key = tid, event.rsplit("_", 1)[-1]
        if "_enter_" in event:
            incomplete += key in pending
            pending[key] = at
        else:
            begin = pending.pop(key, None)
            if begin is None or begin > at:
                incomplete += 1
            elif line[match.end():].strip() not in ("0", "0x0"):
                failed += 1
            else:
                times[comm].append((at - begin) * 1000)
    if not spans:
        raise ValueError("no matching perf events inside window")
    result = dict(label=window["label"], samples=samples, sync_errors=failed,
                  unmatched=incomplete + len(pending),
                  observed_s={k: round(b - a, 6) for k, (a, b) in spans.items()})
    if samples:
        result["inclusive_cpu_pct"] = {k: round(100 * counts[k] / samples, 2) for k in STACKS}
    result["sync"] = {}
    for comm, values in times.items():
        values.sort()
        n = len(values)
        result["sync"][comm] = dict(
            calls=n, total_ms=round(sum(values), 3), mean_ms=round(sum(values) / n, 3),
            **{f"p{p}_ms": round(values[math.ceil(n * p / 100) - 1], 3) for p in (50, 95, 99)}
        )
    return result


def point_coverage(log_starts, log_ends=None):
    """Join the local first-proof trace to point ordering, including the slowest 1%.

    A control opportunity counts only the observed head of a commit-only
    window. It cannot predict the width of an early batch. The candidate
    counts every admitted member. Neither measure is SQL end-to-end latency.
    """
    heads, totals, decisions = Counter(), Counter(), Counter()
    waits = []
    for path, offset in log_starts.items():
        admitted, windows, responses = {}, {}, {}
        limit = path.stat().st_size if log_ends is None else log_ends[path]
        if not offset <= limit <= path.stat().st_size:
            raise ValueError(("trace truncated", path, offset, limit))
        with path.open("rb") as stream:
            stream.seek(offset)
            while stream.tell() < limit:
                raw = stream.readline(limit - stream.tell())
                if not raw:
                    raise ValueError(("missing trace data", path))
                if b"native_perf" not in raw:
                    continue
                line = raw.decode(errors="replace")
                event = re.sub(r"\x1b\[[0-9;]*m", "", line).partition("native_perf: ")[2]
                if not event.startswith(("read opportunity ", "point admitted ", "point ordered ",
                                         "progress decision ", "proof response ")):
                    continue
                fields = dict(re.findall(r'(\w+)="?(\w+)', event))
                point = fields.get("point_id")
                batch = fields.get("group"), fields.get("round")
                if event.startswith("progress decision "):
                    decisions[fields["reason"]] += 1
                    if fields["reason"] == "eligible" and fields["carry"] == "true":
                        totals["eligible_with_carry"] += 1
                elif event.startswith("proof response ") and "transport_us" in fields:
                    responses.setdefault(batch, int(fields["transport_us"]))
                elif event.startswith("read opportunity "):
                    heads[fields["head"]] += 1
                    if fields["head"] == "point" and int(fields.get("remaining_us", 0)) > 0:
                        source = "queued" if fields["queued"] == "true" else "during_sync"
                        windows[point] = source, int(fields["remaining_us"])
                elif point and event.startswith("point admitted "):
                    admitted[point] = fields["early"] == "true", batch
                elif point and point in admitted and event.startswith("point ordered "):
                    wait = int(fields["proof_us"]) + int(fields["after_proof_us"])
                    early, batch = admitted.pop(point)
                    source, remaining = windows.pop(point, (None, 0))
                    shared = min(remaining, responses.get(batch, 0), int(fields["proof_us"]))
                    if source and batch not in responses:
                        totals["heads_without_response"] += 1
                    # Under contention the lock can absorb the entire overlap.
                    # Exclude such cases from the second sensitivity estimate.
                    contended = fields.get("queue") == "true" and fields.get("bound") != "true"
                    waits.append((wait, source, early, shared, 0 if contended else shared))
        totals["unmatched_admissions"] += len(admitted)
    waits.sort(key=lambda x: x[0], reverse=True)

    def summarize(rows):
        return dict(points=len(rows), early=sum(r[2] for r in rows),
                    observed_heads=dict(Counter(r[1] for r in rows if r[1])))

    # Recompute percentiles from individual waits. This is a head-only
    # sensitivity check holding the original response and batching fixed.
    def p99(values):
        return sorted(values)[math.ceil(len(waits) * .99) - 1] if waits else None

    model = dict(observed=p99(r[0] for r in waits), heads=p99(r[0] - r[3] for r in waits),
                 uncontended_heads=p99(r[0] - r[4] for r in waits))
    return dict(all=summarize(waits), slowest_pct=summarize(waits[:math.ceil(len(waits) / 100)]),
                control_heads=dict(heads), decisions=dict(decisions), ordering_p99_us=model, **totals)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path)
    parser.add_argument("label")
    args = parser.parse_args()
    match = [p for p in json.loads(args.summary.read_text()) if p["label"] == args.label]
    if len(match) != 1:
        parser.error("select one label from summary.json")
    print(json.dumps(profile(sys.stdin, match[0]), indent=2))
