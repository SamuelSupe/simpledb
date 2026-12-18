"""Concurrent unkeyed cross-Cell writes with exact per-request reconciliation."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import http.client
import signal
import tempfile
import threading
import time
from pathlib import Path

from hot_replay_drill import latency_ms
from preproduction import Cluster, HttpError, call, eventually, log, query

# Each receipt row holds 40 distinct tickets. Each writer owns disjoint rows,
# and never sends a ticket twice, even when the outcome is unknown.
BITS = 40
TRANSIENT = (OSError, http.client.HTTPException, HttpError)


def metrics(p, names):
    # Get a single sample per process. A recovering Cell can briefly be
    # unavailable after its listener opens. Retry only this read, never a write.
    for attempt in range(4):
        try:
            lines = call(p, "/v1/metrics", timeout=5).splitlines()
            break
        except TRANSIENT as err:
            if attempt == 3 or (isinstance(err, HttpError) and err.status not in (408, 503, 504)):
                raise
            log(stage="metric_retry", attempt=attempt+1, reason=str(err)[:180])
            time.sleep(.2 * 2**attempt)
    values = Counter()
    for line in lines:
        if not line.startswith("simpledb_"):
            continue
        name = line.split("{")[0].split(" ")[0].removeprefix("simpledb_")
        if name in names:
            values[name] += int(line.split()[-1])
    assert set(values) == set(names), ("missing metrics", set(names)-set(values))
    return values


def amount(w, ticket):
    return 1 + ((w + 1) * 48271 + ticket * 69621) % 100003


def group(w, groups):
    return 0 if w % 3 == 0 else 1 + (w - w // 3 - 1) % (groups - 1)


def run(c, args):
    workers, groups = args.workers, args.groups
    a, b = c.routers
    query(a, "CREATE TABLE hot(id BIGINT PRIMARY KEY,v BIGINT,n BIGINT,tickets BIGINT)"
             " PARTITION BY HASH(id) PARTITIONS 3")
    assert [r[2] for r in query(a, "SHOW PARTITIONS FROM hot")["rows"]] == ["cell-1", "cell-2", "cell-3"]
    rows = ",".join(f"({3*g+i},0,0,0)" for g in range(groups) for i in (0, 1))
    query(a, "INSERT INTO hot VALUES " + rows)
    # Exclude initial DDL and the cross-Cell seed INSERT. Counters on a
    # restarted Router begin at zero, so retain its final sample separately.
    def commits(p):
        names = ("dist_tx_2pc_async_total", "dist_tx_2pc_classic_total", "dist_tx_retries_total")
        sample = metrics(p, names)
        return Counter({"async": sample[names[0]], "classic": sample[names[1]], p: sample[names[2]]})

    retired = Counter()
    for p in c.routers:
        retired.subtract(commits(p))

    def totals():
        counts = retired.copy()
        for p in c.routers:
            counts.update(commits(p))
        return counts

    stats = [Counter() for _ in range(workers + 2)]
    outcomes = [bytearray() for _ in range(workers)]
    durations = [[] for _ in range(workers)]
    writer_end = [0.0] * workers
    stop = threading.Event()
    observed = set()
    start = time.monotonic()
    deadline = start + args.seconds

    def fail(i, err, op):
        status = err.status if isinstance(err, HttpError) else "transport"
        if op in ("write", "seed") and isinstance(err, HttpError) and err.commit_unknown():
            # Seed is INSERT IGNORE. A transfer is never resent, its ticket is reconciled below.
            status = "unknown"
        stats[i][f"{op}_{status}"] += 1
        if status not in ("transport", "unknown") and (status not in (408, 409, 503, 504) or err.error.get("retryable") is not True):
            raise err
        kind = (op, status)
        if kind not in observed:
            observed.add(kind)
            log(stage="sample", op=op, status=status, reason=str(err)[:280])
        if status != 409:
            stop.wait(.03)
        return status

    def writer(w):
        base = group(w, groups) * 3
        record, counter = outcomes[w], stats[w]
        seeded = 0
        while not stop.is_set() and time.monotonic() < deadline:
            t = len(record)
            p = c.routers[(w + t) % 2]
            block, bit = divmod(t, BITS)
            key = 3 * (groups + w + block * workers) + 2
            if block == seeded:
                values = ",".join(f"({key+3*j*workers},0,0,0)" for j in range(16))
                try:
                    query(p, "INSERT IGNORE INTO hot VALUES " + values, timeout=20)
                except TRANSIENT as err:
                    fail(w, err, "seed")
                    continue
                seeded += 16
            value = amount(w, t)
            batch = {"statements": [
                {"sql": f"UPDATE hot SET v=v-{value},n=n-1 WHERE id={base}"},
                {"sql": f"UPDATE hot SET v=v+{value} WHERE id={base+1}"},
                {"sql": f"UPDATE hot SET tickets=tickets+{1 << bit},n=n+1 WHERE id={key}"}]}
            sent = time.perf_counter_ns()
            try:
                resp, headers = call(p, "/v1/tx/batch", batch, timeout=20)
            except TRANSIENT as err:
                durations[w].append(time.perf_counter_ns() - sent)
                status = fail(w, err, "write")
                rejected = isinstance(err, HttpError) and err.headers.get("x-simpledb-outcome") == "rejected"
                record.append(0 if status == 409 or rejected else 2)
            else:
                durations[w].append(time.perf_counter_ns() - sent)
                lsn = resp["commit_lsn"]
                assert 0 < lsn == int(headers["x-db-global-ts"]), resp
                assert [(r["lsn"], r["rows_affected"]) for r in resp["results"]] == [(lsn, 1)] * 3, resp
                record.append(1)
                counter["ack"] += 1
        writer_end[w] = time.monotonic()

    def reader(i):
        pairs = f"SELECT id,v,n FROM hot WHERE id < {3*groups} ORDER BY id"
        while not stop.is_set() and time.monotonic() < deadline:
            try:
                if stats[i]["snapshots"] % 2:
                    # Independent pairs must balance within one snapshot even
                    # when errors in separate pairs would cancel in the total.
                    rows = query(c.routers[i % 2], pairs, timeout=30)["rows"]
                    assert len(rows) == 2*groups, rows
                    for j in range(groups):
                        debit, credit = rows[2*j:2*j+2]
                        assert (debit[0], credit[0]) == (3*j, 3*j+1), (debit, credit)
                        assert debit[1] + credit[1] == 0, ("split transfer", debit, credit)
                else:
                    res = query(c.routers[i % 2], "SELECT SUM(v),SUM(n) FROM hot", timeout=30)
                    assert res["rows"] == [[0, 0]], ("inconsistent live snapshot", res)
                stats[i]["pairs" if stats[i]["snapshots"] % 2 else "aggregates"] += 1
                stats[i]["snapshots"] += 1
            except TRANSIENT as err:
                fail(i, err, "read")
            stop.wait(.2)

    def cell_stats():
        names = ("dist_pending_locks", "wal_pending_transactions", "wal_pending_bytes",
                 "wal_admission_rejected_total", "durable_lsn", "dist_gc_safepoint")
        samples = [metrics(p, names) for p in c.cells]
        return {name: [s[name] for s in samples] for name in names}

    def report(stage):
        s, counts = sum(stats, Counter()), totals()
        log(stage=stage, seconds=round(time.monotonic()-start, 2),
            attempts=sum(map(len, outcomes)), min_ack=min(x["ack"] for x in stats[:workers]),
            async_lower_bound=counts["async"], classic=counts["classic"],
            router_tx_retries_lower_bound=[counts[p] for p in c.routers],
            **s, **cell_stats())

    def interrupt(i):
        action, index = [("pause_cell", 1), ("restart_cell", 2), ("restart_router", 1),
                         ("restart_cell", 0), ("pause_cell", 2), ("restart_cell", 1),
                         ("restart_router", 0), ("pause_cell", 0)][i % 8]
        log(stage="fault", action=action, index=index, seconds=round(time.monotonic()-start, 2))
        if action == "pause_cell":
            proc = c.processes[c.cells[index]]
            proc.send_signal(signal.SIGSTOP)
            try:
                stop.wait(4.25)
            finally:
                proc.send_signal(signal.SIGCONT)
        elif action == "restart_cell":
            c.stop(c.cells[index])
            stop.wait(1)
            c.primary(index)
        else:
            # Count before terminating the process. In-flight calls can still
            # finish between this sample and process exit.
            retired.update(commits(c.routers[index]))
            c.stop(c.routers[index])
            stop.wait(1)
            c.router(index)

    with ThreadPoolExecutor(max_workers=workers + 2) as pool:
        jobs = [pool.submit(writer, w) for w in range(workers)]
        jobs += [pool.submit(reader, i) for i in (workers, workers+1)]
        try:
            next_report, faults = start+10, 0
            while time.monotonic() < deadline:
                for job in jobs:
                    if job.done():
                        job.result()
                now = time.monotonic()
                if now >= next_report:
                    report("load")
                    next_report = now + 30
                if args.fault_every and now-start >= (faults+1)*args.fault_every:
                    interrupt(faults)
                    faults += 1
                stop.wait(.2)
        finally:
            stop.set()
        for job in jobs:
            job.result()

    def read(p):
        return query(p, "SELECT id,v,n,tickets FROM hot WHERE n<>0 OR v<>0 OR tickets<>0",
                     timeout=60)["rows"]

    def drained():
        read(b)
        state = cell_stats()
        return not any(sum(state[k]) for k in ("dist_pending_locks", "wal_pending_transactions", "wal_pending_bytes"))

    eventually(drained, timeout=90)
    report("drained")
    assert all(s["ack"] for s in stats[:workers])
    assert all(s["pairs"] and s["aggregates"] for s in stats[workers:])

    def reconcile(p):
        rows = read(p)
        actual = {int(k): (int(v), int(n), int(bits)) for k, v, n, bits in rows}
        assert len(actual) == len(rows), "duplicate row id"
        receipts = []
        balances = Counter()
        counts = Counter()
        uncertain = 0
        for w, record in enumerate(outcomes):
            base = 3*group(w, groups)
            for offset in range(0, len(record), BITS):
                key = 3*(groups + w + offset//BITS*workers) + 2
                v, n, bits = actual.pop(key, (0, 0, 0))
                receipts.append(bits)
                block = record[offset:offset+BITS]
                assert v == 0 and 0 <= bits < 1 << len(block) and n == bits.bit_count(), (key, v, n, bits)
                for bit, status in enumerate(block):
                    present = (bits >> bit) & 1
                    assert status == 2 or present == status, ("wrong outcome", w, offset+bit, status, present)
                    if present:
                        uncertain += int(status == 2)
                        balances[base] += amount(w, offset+bit)
                        counts[base] += 1
        for base in range(0, 3*groups, 3):
            for k, expected in ((base, (-balances[base], -counts[base], 0)), (base+1, (balances[base], 0, 0))):
                got = actual.pop(k, (0, 0, 0))
                assert got == expected, ("mismatched account", k, got, expected)
        assert not actual, list(actual.items())[:4]
        return sum(counts.values()), uncertain, receipts, [counts[g*3] for g in range(groups)]

    result = reconcile(a)
    assert result == reconcile(b)
    counts = totals()
    assert 0 < counts["async"] <= result[0] and counts["classic"] == 0, counts
    # Times include outages, seed work and outstanding writes, excluding the
    # reader tail and reconciliation. Request latencies exclude seed INSERTs.
    elapsed = max(writer_end) - start
    per_group = [0] * groups
    for w, samples in enumerate(durations):
        assert len(samples) == len(outcomes[w])
        per_group[group(w, groups)] += stats[w]["ack"]
    ack = latency_ms(ns for w, samples in enumerate(durations)
                     for ns, status in zip(samples, outcomes[w]) if status == 1)
    assert ack["count"] == sum(per_group) == result[0] - result[1]
    log(stage="write_window", seconds=round(elapsed, 3), ack=ack,
        http_attempt=latency_ms(ns for samples in durations for ns in samples),
        ack_per_sec=round(ack["count"]/elapsed, 3), committed_per_sec=round(result[0]/elapsed, 3),
        router_tx_retries_lower_bound=[counts[p] for p in c.routers],
        hot_ack=per_group[0], other_ack=sum(per_group[1:]), ack_by_group=per_group,
        hot_committed=result[3][0], other_committed=sum(result[3][1:]), committed_by_group=result[3])
    before = time.monotonic()
    for p in c.cells:
        c.stop(p)
    for i in range(3):
        c.primary(i)
    eventually(drained, timeout=90)
    assert result == reconcile(a) == reconcile(b)
    log(stage="reconciled", committed=result[0], unknown_committed=result[1], faults=faults,
        cold_restart_seconds=round(time.monotonic()-before, 3), **cell_stats())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True)
    parser.add_argument("--workers", type=int, default=64)
    parser.add_argument("--groups", type=int, default=12)
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--fault-every", type=int, default=75)
    args = parser.parse_args()
    if not __debug__ or args.workers < args.groups or args.groups < 2 or args.seconds < 1:
        parser.error("require assertions, workers >= groups >= 2, and positive duration")
    args.mode = "ddl"
    with tempfile.TemporaryDirectory(prefix="sdb-hot-") as tmp:
        cluster = Cluster(Path(tmp), args)
        try:
            for i in range(3):
                cluster.primary(i)
            for i in range(2):
                cluster.router(i)
            log(stage="configuration", seconds=args.seconds, workers=args.workers, groups=args.groups,
                hot_writers=sum(group(w, args.groups) == 0 for w in range(args.workers)),
                fault_every=args.fault_every)
            run(cluster, args)
        finally:
            cluster.close()
