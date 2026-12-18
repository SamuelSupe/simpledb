"""Race keyed transactions across Routers while restarting their three primary Cells."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import math
from pathlib import Path
import tempfile
import threading
import time

from preproduction import Cluster, HttpError, call, eventually, log, query


PATH = "/v1/tx/batch"
READ = "SELECT id,v,n FROM hot ORDER BY id"


def latency_ms(samples):
    ordered = sorted(samples)
    return dict(count=len(ordered), max_ms=round(ordered[-1] / 1e6, 3),
                **{f"p{q}_ms": round(ordered[math.ceil(len(ordered)*q/100)-1] / 1e6, 3)
                   for q in (50, 95, 99)})


def retry_reason(err, category):
    if category not in ("http_409", "http_503"):
        return category
    message = err.error.get("message", "")
    if category == "http_409":
        if err.error.get("code") == 1020:
            if ": cts " in message and " < min " in message:
                return "409_commit_below_min"
            if ": conflict " in message or ": 1PC conflict " in message:
                return "409_newer_version"
            return "409_write_conflict"
        if message.startswith("distributed transaction aborted:"):
            return "409_rolled_back" if ": rb " in message else "409_aborted"
        if message.startswith("stale partition epoch"):
            return "409_stale_epoch"
    elif "WAL commit queue" in message:
        return "503_wal_queue"
    elif "rpc " in message:
        return "503_rpc"
    elif "etcd" in message or "TSO" in message:
        return "503_coordinator"
    return category + "_other"


def transfer(i, groups):
    debit = 3 * (i % groups) + 1
    credit = debit + 1 + (i // groups) % 2
    # Vary both amount and counter. There is deliberately no receipt table
    # with a unique constraint that could mask a second execution.
    amount = 1 + (i * 7919) % 100003
    body = {"statements": [
        {"sql": f"UPDATE hot SET v=v-{amount},n=n-1 WHERE id={debit}"},
        {"sql": f"UPDATE hot SET v=v+{amount},n=n+1 WHERE id={credit}"},
    ]}
    # Vary the first target to spread the decision records across Cells.
    if i % 3 == 2:
        body["statements"].reverse()
    return f"move-{i}", body, debit, credit, amount


def run(c):
    a, b = c.routers
    groups, pairs = c.args.groups, c.args.workers // 2
    query(a, "CREATE TABLE hot(id BIGINT PRIMARY KEY,v BIGINT,n BIGINT) "
             "PARTITION BY HASH(id) PARTITIONS 3")
    parts = query(b, "SHOW PARTITIONS FROM hot")["rows"]
    assert [r[2] for r in parts] == ["cell-1", "cell-2", "cell-3"], parts
    accounts = [[k, 0, 0] for k in range(1, 3 * groups + 1)]
    query(a, "INSERT INTO hot VALUES " + ",".join(f"({k},0,0)" for k, _, _ in accounts))
    assert query(b, READ)["rows"] == accounts

    stop = threading.Event()
    receipts = {}
    snapshots = []
    stats = Counter()
    reasons = Counter()
    logical_ns, http_ns = [], []
    lock = threading.Lock()

    def read(router):
        def attempt():
            try:
                return query(router, READ)
            except HttpError as e:
                if e.status not in (408, 409, 503) or e.error.get("retryable") is not True:
                    raise AssertionError(str(e)) from e
                stats["read_retries"] += 1
                raise
            except (OSError, http.client.HTTPException):
                stats["read_retries"] += 1
                raise
        return eventually(attempt)

    def submit(router, key, body, measure=False):
        deadline = time.monotonic() + 45
        tries = 0
        while True:
            sent = time.perf_counter_ns()
            try:
                res, h = call(router, PATH, body, key=key, timeout=15)
                if measure:
                    http_ns.append(time.perf_counter_ns() - sent)
                lsn = res["commit_lsn"]
                assert [(r["lsn"], r["rows_affected"]) for r in res["results"]] == [(lsn, 1)] * 2, res
                return lsn, h.get("x-idempotency-replayed") == "true"
            except (HttpError, OSError, http.client.HTTPException) as e:
                if measure:
                    http_ns.append(time.perf_counter_ns() - sent)
                if isinstance(e, HttpError) and e.commit_unknown():
                    # Resolve the original request with exactly the same key and payload.
                    category = "commit_unknown"
                elif isinstance(e, HttpError):
                    if (e.status not in (408, 409, 503) or e.error.get("retryable") is not True
                            or "Idempotency-Key reused" in str(e)):
                        raise
                    category = f"http_{e.status}"
                    if e.status == 503 and "prior request is still committing" in str(e):
                        category = "http_503_in_flight"
                    if e.status == 409 and "key locked" in str(e):
                        category = "http_409_locked"
                else:
                    category = "disconnect"
                if time.monotonic() > deadline:
                    raise
                with lock:
                    stats[category] += 1
                    if measure:
                        reasons[retry_reason(e, category)] += 1
                time.sleep(min(.2, .003 * 2 ** min(tries, 7)))
                tries += 1

    def apply(rows, i):
        _, _, debit, credit, amount = transfer(i, groups)
        for k, sign in ((debit, -1), (credit, 1)):
            rows[k-1][1] += sign * amount
            rows[k-1][2] += sign

    def record(i, lsn):
        with lock:
            assert i not in receipts
            receipts[i] = lsn

    def counters():
        totals = Counter()
        for router in c.routers:
            for line in call(router, "/v1/metrics").splitlines():
                if line.startswith(("simpledb_dist_tx_", "simpledb_dist_locks_resolved_total ")):
                    name, value = line.split()
                    totals[name] += int(value)
        return totals

    initial = counters()
    # Never consume the HTTP response. The independent reader establishes
    # that the transfer committed before we restart the decision Cell.
    key, body, debit, _, amount = transfer(0, groups)
    conn = http.client.HTTPConnection("127.0.0.1", a, timeout=15)
    try:
        conn.request("POST", PATH, json.dumps(body), {"Content-Type": "application/json",
                                                     "Idempotency-Key": key})
        eventually(lambda: query(b, READ)["rows"][debit-1][1] == -amount)
    finally:
        conn.close()
    c.stop(c.cells[1])
    c.primary(1)
    lsn, replay = submit(b, key, body)
    assert replay
    record(0, lsn)
    apply(accounts, 0)
    assert read(b)["rows"] == accounts
    log(stage="lost_response_replayed", lsn=lsn)

    def worker(w):
        with ThreadPoolExecutor(max_workers=1) as peer:
            i = w + 1
            while not stop.is_set():
                key, body, *_ = transfer(i, groups)
                sent = time.perf_counter_ns()
                x = peer.submit(submit, a, key, body, True)
                right, replay_b = submit(b, key, body, True)
                left, replay_a = x.result()
                logical_ns.append(time.perf_counter_ns() - sent)
                assert left == right and (replay_a or replay_b), (key, left, right, replay_a, replay_b)
                record(i, left)
                i += pairs

    before_load = counters()
    start = time.monotonic()
    last = 0
    with ThreadPoolExecutor(max_workers=pairs) as pool:
        futures = [pool.submit(worker, w) for w in range(pairs)]
        try:
            faults = iter((c.args.seconds * (j+1) / 7, k) for j, k in enumerate([1, 2, 0] * 2))
            fault = next(faults)
            while (elapsed := time.monotonic() - start) < c.args.seconds:
                for job in futures:
                    if job.done():
                        job.result()
                if fault and elapsed >= fault[0]:
                    index = fault[1]
                    c.stop(c.cells[index])
                    time.sleep(.35)
                    c.primary(index)
                    log(stage="restart", seconds=round(elapsed, 2), cell=index+1, keys=len(receipts))
                    fault = next(faults, None)
                # No partial transaction may be hidden by an opposite skew in another group.
                result = read(c.routers[len(snapshots) % 2])
                rows = result["rows"]
                assert [x[0] for x in rows] == [x[0] for x in accounts], rows
                for j in range(0, len(rows), 3):
                    group = rows[j:j+3]
                    assert sum(x[1] for x in group) == sum(x[2] for x in group) == 0, group
                snapshots.append((result["lsn"], rows))
                if elapsed >= last + 15:
                    log(stage="load", seconds=round(elapsed, 2), keys=len(receipts), snapshots=len(snapshots), **stats)
                    last = elapsed
                time.sleep(.11)
        finally:
            stop.set()
        for job in futures:
            job.result()
    elapsed = time.monotonic() - start
    after_load = counters()
    assert fault is None and len(receipts) > pairs
    # Measure only live pairs (including retries and draining in-flight pairs).
    # The lost-response probe and cold replays remain in the original totals.
    assert len(logical_ns) == len(receipts)-1
    assert len(http_ns) == 2*len(logical_ns) + sum(reasons.values())
    log(stage="write_window", seconds=round(elapsed, 3), keys=len(logical_ns),
        keys_per_sec=round(len(logical_ns)/elapsed, 3), logical=latency_ms(logical_ns),
        http_attempt=latency_ms(http_ns), retries=sum(reasons.values()), retry_reasons=reasons,
        read_retries=stats["read_retries"],
        router_delta={n.removeprefix("simpledb_dist_"): after_load[n]-before_load[n] for n in after_load})

    # Match every observed snapshot against the exact set of committed keys at
    # that timestamp. Conservation alone would miss a stale but balanced read.
    pending = sorted(receipts, key=receipts.get, reverse=True)
    accounts = [[k, 0, 0] for k, _, _ in accounts]
    for ts, rows in sorted(snapshots):
        while pending and receipts[pending[-1]] <= ts:
            apply(accounts, pending.pop())
        assert rows == accounts, ("snapshot", ts, rows, accounts)
    for i in pending:
        apply(accounts, i)
    log(stage="snapshots_verified", snapshots=len(snapshots), keys=len(receipts), **stats)

    def reconcile():
        for router in c.routers:
            rows = read(router)["rows"]
            assert rows == accounts, (router, rows, accounts)
        for p in c.cells:
            metrics = call(p, "/v1/metrics").splitlines()
            for name in ("simpledb_dist_pending_locks", "simpledb_wal_pending_transactions",
                         "simpledb_wal_pending_bytes"):
                values = [int(line.split()[-1]) for line in metrics if line.startswith(name + "{")]
                assert values
                if sum(values):
                    return False
        return True

    eventually(reconcile)
    restart = time.monotonic()
    for p in c.cells:
        c.stop(p)
    for index in range(3):
        c.primary(index)
    eventually(reconcile)
    log(stage="cold_restart", seconds=round(time.monotonic()-restart, 2), keys=len(receipts))

    def verify(item):
        i, commit = item
        key, body, *_ = transfer(i, groups)
        assert submit(c.routers[i % 2], key, body) == (commit, True), key

    with ThreadPoolExecutor(max_workers=pairs) as pool:
        list(pool.map(verify, receipts.items()))
    eventually(reconcile)
    delta = counters() - initial
    classic = delta["simpledb_dist_tx_2pc_classic_total"]
    asynchronous = delta["simpledb_dist_tx_2pc_async_total"]
    # Lost primary acknowledgements can produce fewer Router-side successes.
    assert 0 < classic + asynchronous <= len(receipts), delta
    if c.args.classic:
        assert not asynchronous, delta
    else:
        assert asynchronous > 0, delta
    retries = sum(n for k, n in stats.items() if k != "read_retries")
    log(stage="verified", keys=len(receipts), classic=classic, async_commits=asynchronous,
        groups=groups, workers=pairs*2, retries=retries,
        seconds=round(time.monotonic()-start, 2), cold_replays=len(receipts), snapshots=len(snapshots), **stats)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True)
    parser.add_argument("--etcd")
    parser.add_argument("--classic", action="store_true", help="disable Async Commit on both Routers")
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--groups", type=int, default=2)
    args = parser.parse_args()
    if not __debug__ or args.workers < 2 or args.workers % 2 or args.groups < 1 or args.seconds < 12:
        parser.error("requires assertions, worker pairs, positive groups and at least 12 seconds")
    args.mode = "drill" if args.etcd else "ddl"
    with tempfile.TemporaryDirectory(prefix="simpledb-replay-") as tmp:
        cluster = Cluster(Path(tmp), args)
        try:
            cluster.start()
            run(cluster)
        finally:
            cluster.close()
