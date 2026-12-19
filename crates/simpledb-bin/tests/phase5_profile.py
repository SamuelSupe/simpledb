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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path)
    parser.add_argument("label")
    args = parser.parse_args()
    match = [p for p in json.loads(args.summary.read_text()) if p["label"] == args.label]
    if len(match) != 1:
        parser.error("select one label from summary.json")
    print(json.dumps(profile(sys.stdin, match[0]), indent=2))
