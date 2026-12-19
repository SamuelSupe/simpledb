"""Native HTTP workload, independent N/G/partition counts, and cold ledger verification."""

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import threading
import time

from managed_local_bench import HEADERS, PAYLOAD, STRIDE, percentiles, save
from native_cluster import Cluster, load_chunk


def boundaries(upper, n):
    if not 1 <= n <= upper:
        raise ValueError((upper, n))
    return [upper * i // n for i in range(1, n+1)]


def placement(c, client, name, edges, create=False):
    if create:
        parts = ", ".join(f"PARTITION p{i} VALUES LESS THAN ({v})" for i, v in enumerate(edges))
        extra = ", padding VARCHAR(256)" if name == "bench_read" else ""
        client.sql(f"CREATE TABLE {name}(id BIGINT PRIMARY KEY, v BIGINT{extra}) "
                   f"PARTITION BY RANGE(id) ({parts})")
    rows = sorted(client.sql("SHOW PARTITIONS FROM " + name)["rows"], key=lambda row: int(row[0]))
    actual = [r[2] for r in rows]
    expected = set(c.cfg["streams"])
    if (len(rows) != len(edges) or set(actual) != expected or
            any(row[3] != "Active" for row in rows)):
        raise AssertionError((expected, rows))
    return actual


def seed(c, args, reuse=False):
    edges = {"bench_read": boundaries(args.rows, args.partitions),
             "bench_log": boundaries(STRIDE, args.partitions)}
    with closing(c.connect()) as client:
        layout = {k: placement(c, client, k, v, not reuse) for k, v in edges.items()}

        def load(i):
            with closing(c.connect(i % len(c.nodes) + 1)) as conn:
                for lo in range(i*500, args.rows, 500*4):
                    hi = min(lo+500, args.rows)
                    chunk = ",".join(f"({k},{k*7},'{PAYLOAD}')" for k in range(lo, hi))
                    if load_chunk(conn, "INSERT INTO bench_read VALUES " + chunk)["affected"] != hi-lo:
                        raise AssertionError(lo)
        if not reuse:
            with ThreadPoolExecutor(4) as pool:
                list(pool.map(load, range(4)))
            # The connection that created the tables was idle during the load.
            # Reconnect with its original generation before verifying the ranges.
            client.close()
        totals = Counter()
        for idx, hi in enumerate(edges["bench_read"]):
            lo = edges["bench_read"][idx-1] if idx else 0
            stmt = f"SELECT count(*),sum(id),sum(v) FROM bench_read WHERE id >= {lo} AND id < {hi}"
            row = [int(x) for x in client.sql(stmt)["rows"][0]]
            expected = (lo+hi-1)*(hi-lo)//2
            if row != [hi-lo, expected, expected*7]:
                raise AssertionError((stmt, row))
            totals[layout["bench_read"][idx]] += row[0]
        if len(totals) != len(c.cfg["streams"]):
            raise AssertionError(totals)
    doc = dict(edges=edges, layout=layout, seeded_rows=totals)
    save(args.output/"placement.json", doc)
    return doc


def metrics(c, output, label):
    at = time.monotonic()
    with ThreadPoolExecutor(len(c.nodes)) as pool:
        nodes = list(pool.map(c.status, list(c.nodes)))
    rss, cpu = 0, 0
    for p in list(c.nodes.values()):
        fields = Path(f"/proc/{p.pid}/stat").read_text().split()
        cpu += (int(fields[13])+int(fields[14])) / os.sysconf("SC_CLK_TCK")
        rss += int(fields[23]) * os.sysconf("SC_PAGE_SIZE")
    sample = dict(at=at, end=time.monotonic(), label=label, cpu=cpu, rss=rss, nodes=nodes)
    with (output/"metrics.jsonl").open("a") as f:
        f.write(json.dumps(sample, separators=(",", ":"))+"\n")
    return sample


def leaders(s):
    return {g["group"]: (n, g) for n in s["nodes"] if n for g in n["groups"]
            if g["peer"] == g["leader"] and g["fault"] is None}


def drain(c, out, label, timeout=120):
    start = time.monotonic()
    while time.monotonic()-start < timeout:
        sample = metrics(c, out, label)
        elected = leaders(sample)
        cache_busy = any(s.get("caching", False) for n in sample["nodes"] if n
                         for s in n.get("lsm", {}).values())
        merges = any(s["running"] or s.get("pending", False)
                     for g, (n, _) in elected.items() if g > 1
                     for s in [n.get("lsm", {}).get(str(g))] if s)
        if not (cache_busy or merges) and len(elected) == len(c.cfg["streams"])+1 and all(
            f["last_business"] <= f["protected_index"] and not f["closing"] and
            f["debt"] == f["prewrite_bytes"] == f["staged_ddl_bytes"] == 0
            for g, (n, _) in elected.items() if g > 1 for f in [n["streams"][str(g)]]
        ):
            return round(time.monotonic()-start, 3)
        time.sleep(.1)
    raise TimeoutError(("archive or replica backlog", label, out))


def costs(before, after):
    def sum_node(sample, source):
        v = Counter()
        for row in sample["nodes"]:
            if row and row.get(source):
                # Group position maps and the last verified cut are gauges,
                # retained in metrics.jsonl, never per-window deltas.
                gauges = ("shadow_sequence", "shadow_safe_ts", "shadow_transactions")
                v.update({k: n for k, n in row[source].items()
                          if isinstance(n, (int, float)) and k not in gauges})
        return v

    def sum_group(sample, meta):
        v = Counter()
        for row in sample["nodes"]:
            if row:
                for g in row["groups"]:
                    if (g["group"] == 1) == meta:
                        v.update(g["counters"])
        return v
    report = {source: sum_node(after, source)-sum_node(before, source)
              for source in ("data_sync", "meta_sync", "clock", "objects", "archive")}
    for source, meta in (("meta", True), ("data", False)):
        report[source] = sum_group(after, meta)-sum_group(before, meta)
    for counters in report.values():
        for key in list(counters):
            if key.startswith("peak_"):
                counters.pop(key)
    report["replicas"] = {
        id_: dict(leader=g["leader"], voters=g["voters"], applied=g["applied"],
                  counters=g["counters"], pipeline=n["pipelines"].get(str(id_)),
                  storage=n["streams"].get(str(id_)))
        for id_, (n, g) in leaders(after).items()
    }
    return report


def is_write(i, kind, clients):
    return kind == "write" or (kind == "mixed" and (i//clients+i%clients) % 2 == 1)


def statement(i, kind, args):
    # Independent of node and partition count. All logical write keys are
    # unique across the run. Adjacent keys in the permutation are far apart.
    if 2*i+1 >= STRIDE:
        raise ValueError("logical key range exhausted")
    if not is_write(i, kind, args.clients):
        key = ((i*2654435761 + args.seed) & 0xffffffff)*args.rows >> 32
        return "read", [key], f"SELECT v,padding FROM bench_read WHERE id={key}"
    count = 2 if args.cross_every and i % args.cross_every == 0 else 1
    keys = [((2*i+j)*381966011+args.seed) % STRIDE for j in range(count)]
    return "write", keys, "INSERT INTO bench_log VALUES " + ",".join(f"({k},{k*7})" for k in keys)


def request(conn, sql, op, keys, token, trace_id=None):
    headers = {**HEADERS}
    if trace_id:
        headers["traceparent"] = f"00-{trace_id}-0000000000000001-00"
    if token:
        headers["Idempotency-Key"] = token
    try:
        conn.request("POST", "/v1/query", json.dumps({"sql":sql}), headers)
        r = conn.getresponse()
        raw = r.read()
        data = json.loads(raw)
        if r.status == 409 and data.get("error", {}).get("code") == "GENERATION_MISMATCH":
            raise RuntimeError(("retired generation", conn.identity, token))
        if r.status != 200 or data.get("error"):
            err = data.get("error", {})
            why = ("unknown" if str(err.get("code")) == "1180" or
                   r.getheader("x-simpledb-outcome") == "unknown" else "failed")
            return why, None, str(err)[:320]
        valid = (data["rows_affected"] == len(keys) if op == "write"
                 else data["rows"] == [[keys[0]*7, PAYLOAD]])
        return ("ok" if valid else "mismatch"), data.get("lsn"), "" if valid else str(data)[:300]
    except (http.client.HTTPException, OSError, ValueError) as exc:
        conn.close()
        return "unknown", None, str(exc)[:300]


def stream_key(placement, op, k):
    table = "bench_read" if op == "read" else "bench_log"
    return placement["layout"][table][bisect_right(placement["edges"][table], k)]


def operation_stats(results, planned_writes, total, elapsed):
    """Keep unsent slots in each operation's deadline denominator."""
    stats = {}
    for op, count in (("read", total-planned_writes), ("write", planned_writes)):
        sent = [r for r in results if r["op"] == op]
        rows = [r for r in sent if r["state"] == "ok"]
        if len(sent) > count or elapsed <= 0:
            raise AssertionError((op, len(sent), count, elapsed))
        timely = sum(r["end"]-r["due"] <= .1 for r in rows)
        stats[op] = dict(planned=count, attempted=len(sent), unsent=count-len(sent),
                         success=len(rows), failed=len(sent)-len(rows),
                         unknown=sum(r["state"] == "unknown" for r in sent),
                         timely_pct=100*timely/count if count else None, qps=len(rows)/elapsed,
                         latency=percentiles([round((r["end"]-r["sent"])*1e6) for r in rows]),
                         scheduled=percentiles([round((r["end"]-r["due"])*1e6) for r in rows]))
    return stats


def write_stalls(ok, placed):
    """Internal gaps between successful completions, independent of client order."""
    writes = [r for r in ok if r["op"] == "write"]
    ends = sorted(r["end"] for r in writes)
    gaps = [(a,b) for a,b in zip(ends, ends[1:]) if b-a > .05]
    midpoints = [(a+b)/2 for a,b in gaps]
    active = [set() for _ in gaps]
    slow = spanning = 0
    for r in writes:
        lo = bisect_left(midpoints, r["sent"])
        hi = bisect_left(midpoints, r["end"])
        # A successful write cannot finish inside a gap. It can still
        # arrive during the first gap whose midpoint it crossed.
        for i in range(lo, hi):
            active[i].update(stream_key(placed, "write", k) for k in r["keys"])
        if r["end"] - r["sent"] > .1:
            slow += 1
            spanning += lo < hi and r["sent"] <= gaps[hi-1][0]
    streams = set(placed["layout"]["bench_log"])
    return dict(count=len(gaps), seconds=sum(b-a for a,b in gaps),
                longest_ms=1000*max((b-a for a,b in gaps), default=0),
                all_streams_busy=sum(s == streams for s in active),
                slow_writes=slow, slow_across_gap=spanning)


def window(c, args, placed, label, profile, offset, ledger, *, observe=metrics, settle=drain, on_start=None):
    """For split:write_rate:seconds keep the read lane's rate, keys and targets fixed."""
    kind, rate, duration = profile
    fixed = int(duration[1:]) if duration.startswith("#") else None
    split = kind == "split"
    if fixed is not None and (rate or split):
        raise ValueError("fixed counts require closed-loop")
    seconds = float(duration) if fixed is None else None
    n = args.clients
    if split:
        readers = args.read_clients if args.read_clients is not None else n//2
        if not 0 < readers < n or args.read_rate < 1 or seconds <= 0:
            raise ValueError("split needs positive read rate, duration and two nonempty client pools")
        read_slots = math.ceil(seconds*args.read_rate)
        write_slots = math.ceil(seconds*rate)
        if read_slots+write_slots > 1_000_000:
            raise ValueError("split window would exceed its key range")
    ready = threading.Barrier(n+1, timeout=60)
    start = None
    def worker(i):
        slot, stride, rps, work, base = i, n, rate, kind, offset
        if split:
            if i < readers:
                stride, rps, work = readers, args.read_rate, "read"
            else:
                slot, stride, work, base = i-readers, n-readers, "write", offset+read_slots
        with ExitStack() as stack:
            conns = [stack.enter_context(closing(c.connect(node))) for node in list(c.nodes)]
            log = stack.enter_context((args.output/f"client-{i}.jsonl").open("a", buffering=128*1024))
            ready.wait()
            ready.wait()
            records = []
            if split and not rps:
                return records
            while True:
                now = time.monotonic()
                if fixed is not None:
                    if slot >= fixed:
                        break
                elif now >= start+seconds:
                    break
                due = start+slot/rps if rps else max(start, now)
                if rps and due >= start+seconds:
                    break
                if due > now:
                    time.sleep(due-now)
                elif rps and now-due >= stride/rps:
                    slot += int((now-due)*rps/stride)*stride
                    continue
                if seconds and time.monotonic() >= start+seconds:
                    break
                idx = base+slot
                # IDs remain disjoint across the staircase even though each
                # read lane replays the same keys on the same ingress nodes.
                logical = slot if split and work == "read" else idx
                op, keys, sql = statement(logical, work, args)
                target = (logical*17+logical//n+args.seed) % len(conns)
                token = (f"bench-{idx}" if op=="write"
                         and not getattr(args, "no_idempotency", False) else None)
                trace = f"{idx+1:032x}" if getattr(args,"trace",False) else None
                sent = time.monotonic()
                state, lsn, detail = request(conns[target], sql, op, keys, token, trace)
                end = time.monotonic()
                entry = dict(ack_wall_us=time.time_ns()//1000, label=label, id=idx, keys=keys, op=op, target=target+1, token=token,
                             due=due, sent=sent, end=end, state=state, lsn=lsn, error=detail)
                if op == "write" and c.identity:
                    entry["receipt"] = getattr(conns[target], "last_receipt", None)
                    if state == "ok" and not entry["receipt"]:
                        raise AssertionError(("no transaction receipt", entry))
                if trace:
                    entry["trace"] = trace
                if token:
                    entry["digest"] = hashlib.sha256(json.dumps(
                        [sql, [], "default", False], separators=(",",":")).encode()).hexdigest()
                log.write(json.dumps(entry, separators=(",",":"))+"\n")
                records.append(entry)
                slot += stride
            return records

    snapshots = []
    with ThreadPoolExecutor(n) as pool:
        tasks = [pool.submit(worker, i) for i in range(n)]
        ready.wait()
        before = observe(c, args.output, label+"-before")
        start = time.monotonic()+.1
        if on_start:
            on_start(start)
        ready.wait()
        while not all(t.done() for t in tasks):
            if time.monotonic() >= start+args.sample*(len(snapshots)+1):
                snapshots.append(observe(c, args.output, label))
            time.sleep(.02)
        results = [r for t in tasks for r in t.result()]
    if not results:
        raise AssertionError(("no requests sent", label))
    after = observe(c, args.output, label+"-after")
    last = max(r["end"] for r in results)
    elapsed = max(seconds or 0, last-start)
    if split:
        planned = read_slots + write_slots
        planned_writes = write_slots
        rate += args.read_rate
    else:
        planned = math.ceil(seconds*rate) if rate else (fixed or len(results))
        if rate or fixed:
            planned_writes = sum(is_write(i, kind, n) for i in range(offset, offset+planned))
        else:
            planned_writes = sum(r["op"] == "write" for r in results)
    stats = dict(label=label, start=start, last=last, rate=rate, seconds=elapsed, planned=planned,
                 unsent=planned-len(results), attempted=len(results), cpu=after["cpu"]-before["cpu"],
                 peak_rss=max(s["rss"] for s in [before, *snapshots, after]),
                 costs=costs(before, after), errors=[], streams={}, cross=0)
    for r in results:
        if r["op"]=="write":
            ledger.append(r)
        if r["state"] != "ok" and len(stats["errors"]) < 8:
            stats["errors"].append(r)
        groups = {stream_key(placed, r["op"], k) for k in r["keys"]}
        stats["cross"] += int(len(groups)>1)
        for stream in groups:
            group = stats["streams"].setdefault(stream, Counter())
            group[r["op"]] += 1
            if r["state"]=="ok":
                group["success"] += 1
    ok = [r for r in results if r["state"]=="ok"]
    stats.update(operation_stats(results, planned_writes, planned, elapsed))
    if planned_writes:
        stats["write_stalls"] = write_stalls(ok, placed)
    if split:
        stats["split"] = dict(read_clients=readers, write_clients=n-readers,
                              read_rate=args.read_rate, write_rate=rate-args.read_rate)
    stats.update(success=len(ok), failed=len(results)-len(ok), qps=round(len(ok)/elapsed,2),
                 unknown=sum(r["state"]=="unknown" for r in results),
                 timely_pct=round(100*sum(r["end"]-r["due"] <= .1 for r in ok)/planned,3))
    stats["drain_s"] = settle(c, args.output, label+"-drain")
    save(args.output/(label+".json"), stats)
    print({k:v for k,v in stats.items() if k not in ("costs","streams","errors")}, flush=True)
    if stats["errors"]:
        print("errors", stats["errors"][:2], flush=True)
    if any(r["state"]=="mismatch" for r in results):
        raise AssertionError(("incorrect reply", label))
    return stats, max(r["id"] for r in results)+1 if not rate else offset+planned


def reconcile(c, args, placed, ledger):
    remaining = {key:r for r in ledger for key in r["keys"]}
    if len(remaining) != sum(len(r["keys"]) for r in ledger):
        raise AssertionError("duplicate planned key")
    states = Counter()
    extra = []
    totals = Counter()
    found = Counter()
    with closing(c.connect()) as client:
        lo = 0
        for i, hi in enumerate(placed["edges"]["bench_log"]):
            stream = placed["layout"]["bench_log"][i]
            while True:
                page = client.sql(f"SELECT id,v FROM bench_log WHERE id >= {lo} AND id < {hi} "
                                  "ORDER BY id LIMIT 4096")["rows"]
                for key, value in page:
                    r = remaining.pop(key, None)
                    if key < lo or key >= hi or r is None or value != key*7:
                        extra.append(key)
                    else:
                        states[r["state"]] += 1
                        totals[stream] += 1
                        found[r["id"]] += 1
                    lo = key+1
                if len(page)<4096:
                    break
            lo = hi
        for r in ledger:
            if (c.identity and args.receipts and r["state"] == "ok" and
                    r.get("receipt") and not r["token"]):
                client.receipt(r["receipt"], r["lsn"])
            if c.identity and (r["state"] != "ok" or args.receipts) and r["token"]:
                result = client.call("/v1/recovery/lookup", dict(
                    source=c.identity, scope="query", key=r["token"],digest=r["digest"]))
                if (result["state"]=="found") != (found[r["id"]] == len(r["keys"])):
                    raise AssertionError((r, result))
                if r["state"]=="ok" and r["lsn"] != result["source_lsn"]:
                    raise AssertionError(("changed receipt", r, result))
    missing = [k for k,r in remaining.items() if r["state"]=="ok"]
    torn = [r["id"] for r in ledger if found[r["id"]] not in (0, len(r["keys"]))]
    bad = [r["id"] for r in ledger if found[r["id"]] and r["state"]=="failed"]
    report = dict(writes=len(ledger), confirmed=sum(r["state"]=="ok" for r in ledger),
                  recovered_rows=states, per_stream=totals, missing=len(missing),
                  unknown_committed=sum(r["state"]=="unknown" and found[r["id"]]==len(r["keys"]) for r in ledger),
                  unknown_absent=sum(r["state"]=="unknown" and not found[r["id"]] for r in ledger),
                  unexpected=len(extra), partial=len(torn), rejected_but_committed=len(bad),
                  examples=(missing+extra+torn+bad)[:8])
    save(args.output/"ledger-check.json", report)
    print("ledger", report, flush=True)
    if missing or extra or torn or bad:
        raise AssertionError(report)
    return report


def parse_profiles(text):
    for stage in text.split(","):
        kind, rate, duration = stage.split(":")
        if kind not in ("read","write","mixed","split") or int(rate)<0:
            raise ValueError(stage)
        yield kind, int(rate), duration


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("exe")
    p.add_argument("--output",required=True,type=Path)
    p.add_argument("--mode",choices=("balanced","strict"),default="balanced")
    p.add_argument("--nodes",type=int,default=3)
    p.add_argument("--groups",type=int,default=3)
    p.add_argument("--partitions",type=int)
    p.add_argument("--rows",type=int,default=1_000_000)
    p.add_argument("--clients",type=int,default=16)
    p.add_argument("--read-clients",type=int,help="read workers for split windows (default: half)")
    p.add_argument("--read-rate",type=int,default=500,help="fixed read offer in split:write_rate:seconds")
    p.add_argument("--seed",type=int,default=1729)
    p.add_argument("--cross-every",type=int,default=0)
    p.add_argument("--sample",type=float,default=1)
    p.add_argument("--receipts",action="store_true")
    p.add_argument("--require-all",action="store_true")
    p.add_argument("--windows",default="read:0:10,write:0:10,mixed:0:10,read:4000:10,write:600:10,mixed:1000:10")
    args = p.parse_args()
    if args.partitions is None:
        args.partitions = args.groups
    if args.partitions < args.groups or min(args.clients,args.sample,args.groups)<1 or args.nodes < 3:
        p.error("use at least three nodes, one client, one partition per group and positive intervals")
    args.output.mkdir(exist_ok=False,parents=True)
    c = Cluster(args.exe, args.output/"volumes", args.mode, n=args.nodes, groups=args.groups)
    ledger, reports = [], []
    with c:
        meta = dict(args=vars(args), cfg=c.cfg, baseline=c.status(1)["baseline"])
        save(args.output/"config.json",meta)
        placed = seed(c, args)
        drain(c, args.output, "seed")
        offset = 0
        for i, profile in enumerate(parse_profiles(args.windows)):
            stats, offset = window(c,args,placed,f"{i:02}-{profile[0]}",profile,offset,ledger)
            reports.append(stats)
    with c:
        metrics(c,args.output,"cold")
        result = reconcile(c, args, placed, ledger)
    if args.require_all and (any(t["failed"] for t in reports)
                             or len(result["per_stream"]) != args.groups):
        raise AssertionError("expected successful writes on every stream")


if __name__ == "__main__":
    main()
