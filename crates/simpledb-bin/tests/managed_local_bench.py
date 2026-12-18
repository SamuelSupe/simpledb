"""Reproducible managed three-node comparisons. See docs/ROUTER_DATANODE_INTEGRATION.md."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import math
import os
from pathlib import Path
import random
import tempfile
import time

from managed_ha_drill import ManagedCluster, eventually, require, call, log, query
from managed_tpch import Tpch

HEADERS = {"Content-Type": "application/json", "X-DB-Read-Preference": "primary", "X-DB-Durability": "sync"}
PAYLOAD = "s" * 240
STRIDE = 1_000_000_000


def save(path, data):
    path.write_text(json.dumps(data, default=str, indent=2))


def sample(c, path, label):
    now = time.monotonic()
    health = [call(p, "/v1/datanode/health")[0] for p in c.cells]
    routers = [call(p, "/v1/metrics") for p in c.routers]
    wal = {}
    for port, node in zip(c.cells, health):
        for ls, state in node["shards"].items():
            if state["role"] != "primary":
                continue
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request("GET", f"/ls/{ls}/v1/metrics")
            resp = conn.getresponse()
            raw = resp.read().decode()
            conn.close()
            require(resp.status == 200, (port, ls, resp.status))
            wal[ls] = [x for x in raw.splitlines() if x.startswith(("simpledb_wal_", "simpledb_mvcc_"))]
    cpu, rss = 0, 0
    for p in set(c.cells + c.routers) & c.processes.keys():
        pid = c.processes[p].pid
        fields = Path(f"/proc/{pid}/stat").read_text().split()
        cpu += (int(fields[13]) + int(fields[14])) / os.sysconf("SC_CLK_TCK")
        rss += int(fields[23]) * os.sysconf("SC_PAGE_SIZE")
    record = dict(label=label, ts=now, cpu=cpu, rss=rss, health=health, routers=routers, wal=wal)
    with path.open("a") as out:
        print(json.dumps(record), file=out)
    return record


def seed_tables(c, rows):
    require(3 <= rows < STRIDE, rows)
    port = c.routers[0]
    for table, width, columns in [
        ("bench_read", (rows + 2) // 3, ", padding VARCHAR(256)"),
        ("bench_log", STRIDE, ""),
    ]:
        query(
            port,
            f"CREATE TABLE {table}(id BIGINT PRIMARY KEY, v BIGINT{columns}) PARTITION BY RANGE(id) "
            f"(PARTITION p0 VALUES LESS THAN ({width}), PARTITION p1 VALUES LESS THAN ({width*2}), "
            f"PARTITION p2 VALUES LESS THAN ({width*3}))",
        )
        placement = query(port, f"SHOW PARTITIONS FROM {table}")["rows"]
        require([p[2] for p in placement] == ["ls-0", "ls-1", "ls-2"], placement)

    def load(start):
        end = min(rows, start + 500)
        values = ",".join(f"({k},{k*7},'{PAYLOAD}')" for k in range(start, end))
        r = query(port, "INSERT INTO bench_read VALUES " + values, timeout=60)
        require(r.get("rows_affected") == end - start, r)

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(load, range(0, rows, 500)))
    require(query(port, "SELECT COUNT(*) FROM bench_read", timeout=60)["rows"] == [[rows]], "seed size")


def percentiles(times):
    if not times:
        return {}
    times.sort()
    return {f"p{p}": round(times[math.ceil(len(times) * p / 100) - 1] / 1000, 3) for p in (50, 95, 99)}


def window(c, args, kind, seconds, label, seq, ledger):
    """Closed loop by default. --rate limits total offered operations per second."""
    metrics = args.output / "metrics.jsonl"
    before = sample(c, metrics, label + "-start")
    start = time.perf_counter() + 0.25
    stop = start + seconds
    width = (args.rows + 2) // 3
    n = args.concurrency

    def worker(i):
        rng = random.Random(args.seed + i)
        connections = [http.client.HTTPConnection("127.0.0.1", p, timeout=35) for p in c.routers]
        successes = {"read": [], "write": []}
        scheduled_us = {"read": [], "write": []}
        errors, missed, slot = [], 0, 0
        with (args.output / f"worker-{i}.jsonl").open("a", buffering=256 * 1024) as out:
            while True:
                scheduled = start + (slot * n + i) / args.rate if args.rate else start
                now = time.perf_counter()
                if scheduled >= stop or now >= stop:
                    break
                if now < scheduled:
                    time.sleep(scheduled - now)
                elif args.rate and now - scheduled >= n / args.rate:
                    skipped = int((now - scheduled) * args.rate / n)
                    missed += skipped
                    slot += skipped
                    continue
                if time.perf_counter() >= stop:
                    break
                write = kind == "write" or (kind == "mixed" and (slot + i) % 2 == 1)
                op = "write" if write else "read"
                router = rng.randrange(len(connections))
                if args.route == "uniform":
                    key = rng.randrange(args.rows)
                    part = key // width
                else:
                    router = 0
                    part = 0 if args.route == "local-primary" else 1
                    key = rng.randrange(part * width, min((part + 1) * width, args.rows))
                if write:
                    key = part * STRIDE + seq[i] * n + i
                    seq[i] += 1
                    sql = f"INSERT INTO bench_log VALUES ({key},{key*7})"
                else:
                    sql = f"SELECT v,padding FROM bench_read WHERE id={key}"
                conn = connections[router]
                sent = time.perf_counter()
                outcome = "unknown"
                try:
                    conn.request("POST", "/v1/query", json.dumps({"sql": sql}), HEADERS)
                    resp = conn.getresponse()
                    raw = resp.read()
                    elapsed = round((time.perf_counter() - sent) * 1e6)
                    result = json.loads(raw)
                    if resp.status == 200 and not result.get("error"):
                        valid = (
                            result.get("rows_affected") == 1
                            if write
                            else result.get("rows") == [[key * 7, PAYLOAD]]
                        )
                        outcome = "ok" if valid else "mismatch"
                    else:
                        outcome = resp.headers.get("x-simpledb-outcome", f"http_{resp.status}")
                    detail = raw[:260].decode(errors="replace") if outcome != "ok" else ""
                except (OSError, http.client.HTTPException, ValueError) as exc:
                    conn.close()
                    elapsed = round((time.perf_counter() - sent) * 1e6)
                    detail = str(exc)
                if write:
                    ledger[i][key] = outcome
                if outcome == "ok":
                    successes[op].append(elapsed)
                    if args.rate:
                        scheduled_us[op].append(round((sent - scheduled) * 1e6) + elapsed)
                elif len(errors) < 5:
                    errors.append((op, key, outcome, detail))
                print(
                    json.dumps(
                        [label, i, slot, op, router, key, outcome, round((sent - start) * 1e6), elapsed]
                    ),
                    file=out,
                )
                slot += 1
        for conn in connections:
            conn.close()
        return successes, errors, missed, slot - missed, time.perf_counter(), scheduled_us

    with ThreadPoolExecutor(n) as pool:
        jobs = [pool.submit(worker, i) for i in range(n)]
        while time.perf_counter() + 10 < stop:
            time.sleep(10)
            sample(c, metrics, label)
        records = [j.result() for j in jobs]
    duration = max(seconds, max(r[4] for r in records) - start)
    after = sample(c, metrics, label + "-end")
    data = dict(
        seconds=round(duration, 3),
        cpu_s=round(after["cpu"] - before["cpu"], 3),
        missed=sum(r[2] for r in records),
        attempts=sum(r[3] for r in records),
        error_samples=[x for r in records for x in r[1]][:5],
    )
    for op in ["read", "write"]:
        times = [v for r in records for v in r[0][op]]
        data[op] = dict(success=len(times), qps=round(len(times) / duration, 2), ms=percentiles(times))
        if args.rate:
            scheduled = [v for r in records for v in r[5][op]]
            data[op]["scheduled_ms"] = percentiles(scheduled)
            data[op]["within_100ms"] = sum(t <= 100_000 for t in scheduled)
    if args.rate:
        data["planned"] = math.ceil(seconds * args.rate)
        data["unsent"] = data["planned"] - data["attempts"]
        data["tail_unsent"] = data["unsent"] - data["missed"]
    data["failed"] = data["attempts"] - sum(data[k]["success"] for k in ("read", "write"))
    log(window=label, **data)
    return data


def reconcile(c, args, ledger):
    expected = {k: v for worker in ledger for k, v in worker.items()}
    remaining = expected.copy()
    c.stop_all()
    c.start_all()
    eventually(c.all_routers_healthy, timeout=120)
    c.stable_reads(timeout=90)
    actual, uncertain, unexpected = 0, 0, []
    for part in range(3):
        lo = part * STRIDE
        while True:
            sql = (
                f"SELECT id,v FROM bench_log WHERE id>={lo} AND id<{(part+1)*STRIDE} "
                "ORDER BY id LIMIT 4096"
            )
            page = query(c.routers[part % len(c.routers)], sql, timeout=60)["rows"]
            for key, value in page:
                result = remaining.pop(key, None)
                if key < lo or result in (None, "rejected") or value != key * 7:
                    unexpected.append(key)
                elif result != "ok":
                    uncertain += 1
                actual += 1
                lo = key + 1
            if len(page) < 4096:
                break
    missing = [k for k, v in remaining.items() if v == "ok"]
    result = dict(
        attempted=len(expected),
        confirmed=sum(v == "ok" for v in expected.values()),
        recovered=actual,
        missing=len(missing),
        unexpected=len(unexpected),
        uncertain_committed=uncertain,
        examples=(missing + unexpected)[:10],
    )
    save(args.output / "ledger-check.json", result)
    log(ledger=result)
    require(not missing and not unexpected, result)
    return result


def bench(c, args):
    if args.profile == "tpch-sf1":
        save(args.output / "metadata.json", dict(args=vars(args), spec=c.spec, initial=c.status()))
        tp = Tpch(c.routers[0], args.output / "tpch")
        tp.reference()
        tp.load()
        sample(c, args.output / "metrics.jsonl", "before")
        tp.run()
        sample(c, args.output / "metrics.jsonl", "after")
        return
    seed_tables(c, args.rows)
    run_windows(c, args)


def run_windows(c, args):
    seq = [0] * args.concurrency
    ledger = [{} for _ in seq]
    save(args.output / "metadata.json", dict(args=vars(args), spec=c.spec, initial=c.status()))
    results = {}
    if args.profile == "comparison":
        plan = [
            ("warmup", "read", 15, "uniform"),
            ("read", "read", 60, "uniform"),
            ("local", "read", 20, "local-primary"),
            ("remote", "read", 20, "remote-primary"),
            ("write-warmup", "write", 10, "uniform"),
            ("write", "write", 60, "uniform"),
            ("mixed-warmup", "mixed", 15, "uniform"),
            ("mixed", "mixed", args.seconds, "uniform"),
        ]
    else:
        kinds = ("read", "write", "mixed") if args.profile == "oltp" else (args.profile,)
        plan = []
        for kind in kinds:
            if args.warmup:
                plan.append((kind + "-warmup", kind, args.warmup, args.route))
            plan.append((kind, kind, args.seconds, args.route))
    for label, kind, seconds, route in plan:
        args.route = route
        results[label] = window(c, args, kind, seconds, label, seq, ledger)
        save(args.output / "summary.json", results)
    for i in range(3):
        time.sleep(1)
        sample(c, args.output / "metrics.jsonl", f"drain-{i}")
    save(args.output / "steady.json", c.status())
    reconcile(c, args, ledger)
    save(args.output / "recovered.json", c.status())
    require(all(not d["failed"] for d in results.values()), "see summary.json for errors")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bin", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--topology", choices=["split2", "split3", "fused"], default="split2")
    p.add_argument("--local-ops", choices=["off", "read"], default="off")
    p.add_argument(
        "--profile", choices=["oltp", "read", "write", "mixed", "tpch-sf1", "comparison"], default="oltp"
    )
    p.add_argument("--route", choices=["local-primary", "remote-primary", "uniform"], default="uniform")
    p.add_argument("--wal", choices=["etcd_pending", "s3_sync"], default="etcd_pending")
    p.add_argument("--etcd", default="etcd")
    p.add_argument("--minio", default="minio")
    p.add_argument("--seed", type=int, default=20261218)
    p.add_argument("--concurrency", type=int, default=16)
    p.add_argument("--seconds", type=int, default=300)
    p.add_argument("--rate", type=int, default=0)
    p.add_argument("--warmup", type=int, default=60)
    p.add_argument("--rows", type=int, default=1_000_000)
    args = p.parse_args()
    if args.profile == "comparison" and args.route != "uniform":
        p.error("comparison controls its own routing windows")
    if not 3 <= args.rows < STRIDE:
        p.error("rows must fit the three partitions")
    if args.topology != "fused" and args.local_ops != "off":
        p.error("local operations require a fused server")
    if min(args.concurrency, args.seconds) < 1 or min(args.rate, args.warmup) < 0:
        p.error("invalid window parameters")
    args.bin = args.bin.resolve(strict=True)
    args.output.mkdir(parents=True)
    args.legacy_bin = args.logs = None
    args.late_start = False
    args.scenario = []
    with tempfile.TemporaryDirectory(prefix="managed-bench-") as tmp:
        c = ManagedCluster(Path(tmp), args)
        try:
            c.setup()
            bench(c, args)
        finally:
            c.close()


if __name__ == "__main__":
    main()
