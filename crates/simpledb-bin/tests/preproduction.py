"""Local, process-isolated v2.0 fault and load drills. See docs/PREPRODUCTION.md."""
import argparse
import base64
import concurrent.futures
import http.client
import json
import math
from pathlib import Path
import re
import signal
import socket
import subprocess
import tempfile
import threading
import time
import uuid


def log(**event):
    print(json.dumps(event, sort_keys=True), flush=True)


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def url(p):
    return f"http://127.0.0.1:{p}"


def eventually(fn, timeout=35):
    start = time.monotonic()
    last = None
    while time.monotonic() - start < timeout:
        try:
            result = fn()
            if result:
                return result
        except (OSError, http.client.HTTPException, RuntimeError) as err:
            last = err
        time.sleep(0.15)
    raise RuntimeError(f"timeout after {timeout}s, last result {last}")


clients = threading.local()


class HttpError(RuntimeError):
    def __init__(self, route, status, body, headers=None):
        super().__init__(f"{route} HTTP {status} {body[:300]}")
        self.status = status
        self.headers = headers or {}
        try:
            self.error = json.loads(body).get("error", {})
        except (ValueError, AttributeError):
            self.error = {}

    def commit_unknown(self):
        return (self.status == 503 and self.headers.get("x-simpledb-outcome") == "unknown"
                and self.error.get("sql_state") == "08007" and self.error.get("retryable") is False)

    def wal_busy(self, retried):
        if self.status != 503 or self.error.get("retryable") is not True:
            return False
        msg = self.error.get("message", "")
        return msg.endswith(": WAL commit queue at capacity") or (
            retried and msg.endswith(": prior request is still committing"))


def call(p, route, body=None, key=None, timeout=10):
    conn = clients.__dict__.get(p)
    # Discard idle sockets before sending. Never retry a possibly sent write.
    if conn is None or conn.timeout != timeout or time.monotonic() - conn.used > 3:
        if conn:
            conn.close()
        conn = http.client.HTTPConnection("127.0.0.1", p, timeout=timeout)
        clients.__dict__[p] = conn
    conn.used = time.monotonic()
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    try:
        conn.request("POST" if body is not None else "GET", route,
                     None if body is None else json.dumps(body), headers)
        resp = conn.getresponse()
        data = resp.read()
        if not 200 <= resp.status < 300:
            raise HttpError(route, resp.status, data, resp.headers)
        if route == "/v1/metrics":
            return data.decode()
        return json.loads(data), resp.headers
    except Exception:
        conn.close()
        clients.__dict__.pop(p, None)
        raise


def query(p, sql, **opts):
    return call(p, "/v1/query", {"sql": sql}, **opts)[0]


class Cluster:
    def __init__(self, root, args):
        self.root, self.args = root, args
        self.processes = {}
        ports = set()
        while len(ports) < 11:
            ports.add(port())
        ports = sorted(ports)
        self.etcd, self.peers = ports[:3], ports[3:6]
        self.cells, self.routers = ports[6:9], ports[9:]
        self.prefix = "/test/" + uuid.uuid4().hex

    def spawn(self, p, cmd):
        with open(self.root / f"{p}.log", "ab") as stream:
            self.processes[p] = subprocess.Popen(cmd, stdout=stream, stderr=stream)
        def ready():
            proc = self.processes[p]
            if proc.poll() is not None:
                tail = (self.root / f"{p}.log").read_text()[-1500:]
                raise AssertionError(f"process {p} exited {proc.returncode} {tail}")
            with socket.create_connection(("127.0.0.1", p), timeout=0.5):
                return True
        return ready

    def stop(self, p):
        if old := clients.__dict__.pop(p, None):
            old.close()
        proc = self.processes.pop(p)
        proc.kill()
        proc.wait(timeout=10)

    def member(self, i, *options):
        members = ",".join(f"n{j}={url(p)}" for j, p in enumerate(self.peers))
        p = self.etcd[i]
        return self.spawn(p, [
            self.args.etcd, "--name", f"n{i}", "--data-dir", str(self.root / f"n{i}"),
            "--initial-cluster", members, "--initial-cluster-token", self.prefix,
            "--listen-client-urls", url(p), "--advertise-client-urls", url(p),
            "--listen-peer-urls", url(self.peers[i]),
            "--initial-advertise-peer-urls", url(self.peers[i]), *options])

    def leader(self):
        statuses = [call(p, "/v3/maintenance/status", {}, timeout=2)[0]
                    for p in self.etcd if p in self.processes]
        leaders = {s.get("leader") for s in statuses}
        if len(leaders) != 1 or not statuses[0].get("leader"):
            return None
        for s in statuses:
            if s["header"]["member_id"] == s["leader"]:
                for p in self.etcd:
                    if p in self.processes and call(p, "/v3/maintenance/status", {}, timeout=2)[0]["header"]["member_id"] == s["leader"]:
                        return p

    def primary(self, i):
        p = self.cells[i]
        eventually(self.spawn(p, [
            self.args.bin, "primary", "--listen", f"127.0.0.1:{p}",
            "--cell-id", f"cell-{i+1}", "--storage", (self.root / f"db{i}").as_uri()]))

    def router(self, i, tso=None):
        p = self.routers[i]
        cmd = [self.args.bin, "router", "--listen", f"127.0.0.1:{p}",
               "--primary", url(self.cells[0]), "--distributed", "--cell-id", "cell-1"]
        if tso:
            cmd.extend(["--tso-endpoint", tso, "--async-commit"])
        elif self.args.mode != "ddl":
            cmd.extend(["--coord-backend", "etcd", "--etcd-endpoints",
                        ",".join(map(url, self.etcd)), "--etcd-prefix", self.prefix])
        if hasattr(self.args, "classic"):
            cmd.append("--async-commit=false" if self.args.classic else "--async-commit=true")
        eventually(self.spawn(p, cmd))
        for j in (1, 2):
            call(p, "/v1/router/cells", {"cell_id": f"cell-{j+1}",
                                         "primary_url": url(self.cells[j]), "replica_urls": []})

    def start(self):
        if self.args.mode != "ddl":
            ready = [self.member(i) for i in range(3)]
            for wait in ready:
                eventually(wait)
            eventually(self.leader)
        for i in range(3):
            self.primary(i)
        self.router(0)
        self.router(1)

    def close(self):
        for p in list(self.processes)[::-1]:
            self.stop(p)


def drill(c):
    a, b = c.routers
    query(a, "CREATE TABLE bank(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 6")
    query(b, "INSERT INTO bank VALUES (1,0),(2,0)")
    last = 0

    def check(router, expected):
        nonlocal last
        body, headers = call(router, "/v1/query", {"sql": "SELECT * FROM bank ORDER BY id"})
        assert body["rows"] == [[1, -expected], [2, expected]], body
        ts = int(headers["x-db-global-ts"])
        assert ts > last, (ts, last)
        last = ts
        return True

    batch = {"statements": [{"sql": "UPDATE bank SET v=v-1 WHERE id=1"},
                            {"sql": "UPDATE bank SET v=v+1 WHERE id=2"}]}

    def write(router, n):
        return call(router, "/v1/tx/batch", batch, key=f"transfer-{n}", timeout=12)

    check(a, 0)

    def revisions(sql):
        def current():
            return int(call(c.etcd[0], "/v3/maintenance/status", {})[0]["header"]["revision"])

        query(a, sql)
        before = current()
        for _ in range(100):
            assert query(a, sql)["rows"] == [[1]]
        time.sleep(.03)  # include the last release and any background activity
        return current() - before

    query(a, "CREATE TABLE ordinary (id BIGINT PRIMARY KEY)")
    query(a, "INSERT INTO ordinary VALUES (1)")
    local = revisions("SELECT id FROM ordinary WHERE id=1")
    partitioned = revisions("SELECT id FROM bank WHERE id=1")
    log(stage="access_revisions", queries_per_table=100, local=local, partitioned=partitioned)
    assert local < 100, "local reads registered distributed leases"
    first = eventually(c.leader)
    c.stop(first)
    start = time.monotonic()
    new = eventually(c.leader)
    assert new != first
    eventually(lambda: write(b, 1))
    eventually(lambda: check(a, 1))
    log(stage="leader_replaced", elapsed=round(time.monotonic()-start, 3))
    query(a, "CREATE GLOBAL UNIQUE INDEX by_v ON bank(v)")
    # Keep serving through multiple TSO renewals. A broken keepalive
    # stream used to fence the TSO long after the Raft election finished.
    end = time.monotonic() + 7
    reads = 0
    while time.monotonic() < end:
        assert query(b, "SELECT id FROM bank WHERE v=1")["rows"] == [[2]]
        check(a, 1)
        reads += 2
        time.sleep(.1)
    log(stage="single_member_down", successful_reads=reads)
    second = next(p for p in c.etcd if p in c.processes and p != new)
    c.stop(second)
    time.sleep(2)
    start = time.monotonic()
    try:
        write(a, 2)
    except HttpError as err:
        # The access lease can expire before dispatch or during the batch.
        # Only a definitive rejection permits an unconditional retry.
        outcome = err.headers.get("x-simpledb-outcome")
        assert err.status == 503 and outcome in ("rejected", "unknown"), err
        assert err.error.get("retryable") is (outcome == "rejected"), err
        if outcome == "unknown":
            assert err.error["sql_state"] == "08007", err
        log(stage="quorum_lost", elapsed=round(time.monotonic()-start, 3), outcome=outcome)
    else:
        raise AssertionError("acknowledged with no quorum")
    time.sleep(6)
    start = time.monotonic()
    eventually(c.member(c.etcd.index(first)))
    eventually(c.leader)
    eventually(lambda: check(b, 1))
    eventually(lambda: write(b, 2))
    replay = eventually(lambda: write(a, 2))
    assert replay[1].get("x-idempotency-replayed") == "true"
    check(b, 2)
    log(stage="quorum_restored", elapsed=round(time.monotonic()-start, 3))
    eventually(c.member(c.etcd.index(second)))
    eventually(c.leader)
    c.stop(a)
    start = time.monotonic()
    eventually(lambda: write(b, 3))
    check(b, 3)
    c.router(0)
    check(a, 3)
    log(stage="router_restart", elapsed=round(time.monotonic()-start, 3))
    for i in range(3):
        c.stop(c.etcd[i])
        eventually(c.member(i))
        eventually(c.leader)
        eventually(lambda: check(b, 3))
    log(stage="rolling_restart", final_ts=last, balance_sum=0)

    # Restart the actual TSO leader on its original port while the previous
    # process may still own the lease. Neither Router may issue a lower ts.
    def clock_owner():
        key = base64.b64encode(f"{c.prefix}/_global/tso/leader".encode()).decode()
        records = call(c.etcd[0], "/v3/kv/range", {"key": key})[0].get("kvs")
        if records:
            leader = base64.b64decode(records[0]["value"]).decode()
            return next(p for p in c.routers if url(p) == leader)

    owner = eventually(clock_owner)
    c.stop(owner)
    c.router(c.routers.index(owner))
    for router in c.routers:
        eventually(lambda: check(router, 3))
    log(stage="tso_leader_restart", final_ts=last)

    # Normal reads may already hold a valid schema lease after startup.
    # An explicit snapshot has to register its read boundary with etcd.
    snapshot = {"sql": "SELECT * FROM bank ORDER BY id", "as_of_lsn": last}
    voters = [c.processes[p] for p in c.etcd]
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        try:
            for member in voters:
                member.send_signal(signal.SIGSTOP)
            start = time.monotonic()
            pending = pool.submit(call, a, "/v1/query", snapshot)
            time.sleep(2.5)
            early = pending.done()
        finally:
            for member in voters:
                member.send_signal(signal.SIGCONT)
        response, _ = pending.result()
        assert not early, "snapshot registered without a live quorum"
        assert response["rows"] == [[1, -3], [2, 3]], response
        check(a, 3)
        log(stage="stalled_quorum", elapsed=round(time.monotonic()-start, 3), final_ts=last)


def stress(c):
    a, b = c.routers
    rows, jobs, workers = c.args.rows, c.args.requests, c.args.workers
    assert 0 < workers and rows >= 6 * workers and rows % 512 == 0 and jobs >= workers * 10

    def pair(w):
        return (3*w + w % 3, 3*w + (w+1) % 3)

    def metrics():
        fields = {
            "locks": ("simpledb_dist_pending_locks", sum),
            "pending_wal": ("simpledb_wal_pending_transactions", sum),
            "pending_bytes": ("simpledb_wal_pending_bytes", sum),
            "oldest_us": ("simpledb_wal_oldest_pending_us", max),
            "rejected": ("simpledb_wal_admission_rejected_total", sum),
            "rejected_age": ("simpledb_wal_admission_rejected_oldest_age_total", sum),
            "durable_min": ("simpledb_durable_lsn", min),
            "gc": ("simpledb_dist_gc_safepoint", min),
        }
        prefixes = tuple(name + "{" for name, _ in fields.values())
        cells = []
        for p in c.cells:
            data = call(p, "/v1/metrics")
            cells.append({k.split("{")[0]: int(v)
                          for k, v in (line.split() for line in data.splitlines()
                                       if line.startswith(prefixes))})
        return {key: reduce(cell[name] for cell in cells)
                for key, (name, reduce) in fields.items()}

    query(a, "CREATE TABLE ledger(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 48")
    # HASH on an integer key uses key % partition_count. Check the actual
    # placements before counting a pair of updates as a cross-Cell transfer.
    placement = {row[0]: row[2] for row in query(b, "SHOW PARTITIONS FROM ledger")["rows"]}
    assert len(placement) == 48 and len(set(placement.values())) == 3, placement
    for w in range(workers):
        debit, credit = pair(w)
        assert placement[debit % 48] != placement[credit % 48], (w, placement)
    start = time.monotonic()

    def seed(begin):
        data = ",".join(f"({n},0)" for n in range(begin, begin+512))
        rollbacks = 0
        for attempt in range(6):
            try:
                out = query(c.routers[(begin // 512) % 2], "INSERT INTO ledger VALUES " + data,
                            timeout=60, key=f"seed-{begin}")
                assert out["rows_affected"] == 512, out
                return attempt, rollbacks
            except HttpError as error:
                rolled_back = (error.status == 409 and error.error.get("sql_state") == "40001"
                               and re.fullmatch(r"distributed transaction aborted: txn [0-9]+ rolled back",
                                                error.error.get("message", "")) is not None)
                rollbacks += int(rolled_back)
                if attempt == 5 or error.error.get("retryable") is not True or not (
                        error.status == 503 or rolled_back):
                    raise
                time.sleep(.2 * 2**attempt)

    seed_retries = seed_rollbacks = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(workers, 4)) as pool:
        for batches, (retries, rollbacks) in enumerate(pool.map(seed, range(0, rows, 512)), 1):
            seed_rollbacks += rollbacks
            seed_retries += retries
            if batches % 256 == 0:
                log(stage="seeding", rows=batches*512, seconds=round(time.monotonic()-start))
    assert query(b, "SELECT COUNT(*) FROM ledger",timeout=60)["rows"] == [[rows]]
    log(stage="seed", retries=seed_retries, rolled_back=seed_rollbacks, rows=rows,
        elapsed=round(time.monotonic()-start, 3))
    start = time.monotonic()
    barrier = threading.Barrier(workers)
    initial = metrics()

    def etcd_status():
        status = [call(p, "/v3/maintenance/status", {}, timeout=5)[0] for p in c.etcd]
        assert all(not s.get("errors") for s in status), status
        return {"etcd_bytes_max": max(int(s["dbSize"]) for s in status),
                "etcd_revision": max(int(s["header"]["revision"]) for s in status)}

    log(stage="initial", wal_retries=c.args.wal_retries, **initial, **etcd_status())
    failed = threading.Event()
    completed = [0] * workers
    retries = [0] * workers
    recovered_replays = [0] * workers

    def transfer(w, p, batch, key):
        for attempt in range(c.args.wal_retries + 1):
            try:
                res, headers = call(p, "/v1/tx/batch", batch, key=key, timeout=30)
                return res, headers.get("x-idempotency-replayed") == "true", attempt
            except HttpError as err:
                if attempt == c.args.wal_retries or not err.wal_busy(attempt > 0):
                    raise
                retries[w] += 1
                time.sleep(.1 * 2**attempt)

    def worker(w):
        debit, credit = pair(w)
        batch = {"statements": [{"sql": f"UPDATE ledger SET v=v-1 WHERE id={debit}"},
                                {"sql": f"UPDATE ledger SET v=v+1 WHERE id={credit}"}]}
        samples = {"read": [], "transfer": [], "replay": []}
        total = 0
        barrier.wait()
        for i in range(w, jobs, workers):
            if failed.is_set():
                break
            cycle = i // workers
            p = c.routers[(cycle + w) % 2]
            t = time.perf_counter_ns()
            if cycle % 10 in (0, 1, 2):
                replay = cycle % 10 == 2
                key = f"w{w}-{cycle-int(replay)}"
                res, was_replayed, attempt = transfer(w, p, batch, key)
                if not replay and attempt and was_replayed:
                    recovered_replays[w] += 1
                else:
                    assert was_replayed == replay, (i, res)
                total += int(not replay)
                op = "replay" if replay else "transfer"
            else:
                target = debit if cycle % 2 else credit
                if cycle % 3 == 0:
                    target = 3*workers + ((i*7919) % (rows-3*workers))
                out = query(p, f"SELECT v FROM ledger WHERE id={target}", timeout=30)
                expect = -total if target == debit else total if target == credit else 0
                assert out["rows"] == [[expect]], (i, out, expect)
                op = "read"
            samples[op].append((time.perf_counter_ns()-t)/1e6)
            completed[w] += 1
        return samples, total

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        jobs_running = [pool.submit(worker, w) for w in range(workers)]
        while True:
            done, pending = concurrent.futures.wait(jobs_running, timeout=10,
                                                    return_when=concurrent.futures.FIRST_EXCEPTION)
            for f in done:
                if f.exception():
                    failed.set()
                    try:
                        stats = metrics()
                    except Exception as err:
                        stats = {"metrics_error": str(err)}
                    log(stage="failed", completed=sum(completed), retries=sum(retries),
                        seconds=round(time.monotonic()-start, 3), **stats)
                    f.result()
            if not pending:
                break
            log(stage="load", seconds=round(time.monotonic()-start), workers=len(pending),
                completed=sum(completed), retries=sum(retries), **metrics())
        results = [f.result() for f in jobs_running]
    elapsed = time.monotonic()-start
    assert sum(completed) == jobs, completed
    for op in ("read", "transfer", "replay"):
        x = sorted(t for samples, _ in results for t in samples[op])
        log(stage=op, count=len(x), **{f"p{q}_ms": round(x[math.ceil(len(x)*q/100)-1], 2)
                                      for q in (50, 95, 99)})
    expected = sum(total for _, total in results)

    def reconcile():
        for w, (_, n) in enumerate(results):
            for k, v in zip(pair(w), (-n, n)):
                assert query(b, f"SELECT v FROM ledger WHERE id={k}")["rows"] == [[v]], k
        assert query(a, "SELECT COUNT(*), SUM(v) FROM ledger", timeout=60)["rows"] == [[rows, 0]]
        return True
    reconcile()
    final = metrics()
    assert final["locks"] == final["pending_wal"] == final["pending_bytes"] == 0, final
    if workers >= 3:
        assert final["durable_min"] > initial["durable_min"], (initial, final)
    if elapsed > 30:
        assert final["gc"] > initial["gc"], (initial, final)
    log(stage="committed", **final, **etcd_status(), seconds=round(elapsed, 3), requests=jobs,
        requests_per_sec=round(jobs/elapsed, 2), transfers=expected,
        retries=sum(retries), recovered_replays=sum(recovered_replays), attempts=jobs+sum(retries))
    start = time.monotonic()
    for p in c.cells:
        c.stop(p)
    for i in range(3):
        c.primary(i)
    eventually(reconcile, timeout=60)
    log(stage="cold_restart", seconds=round(time.monotonic()-start, 3), rows=rows, balance_sum=0)


def interrupt_ddl(c):
    # Use a large enough copy to hit the actual WAL/backfill boundaries.
    # The subprocess is stopped only after the indicated durable transition.
    a, b = c.routers
    before_publish = c.args.mode == "ddl"
    count = 24576
    query(a, """CREATE TABLE moves(id BIGINT PRIMARY KEY,v BIGINT)
        PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (4096),
        PARTITION p1 VALUES LESS THAN (8192),PARTITION p2 VALUES LESS THAN MAXVALUE)""")
    for start in range(0, count, 512):
        values = ",".join(f"({k},{k+1})" for k in range(start, start+512))
        query(a, "INSERT INTO moves VALUES " + values, timeout=30)
    split = ("ALTER TABLE moves SPLIT PARTITION p2 AT (16000) "
             "INTO (PARTITION left_p, PARTITION right_p ON CELL 'cell-2')")
    index = "CREATE GLOBAL UNIQUE INDEX by_v ON moves(v)"
    statement = index if before_publish else split
    if not before_publish:
        query(a, index, timeout=90)
        query(a, "CREATE TABLE side_work(id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3")
    phase = "prepared" if before_publish else "committed"
    checked_copy = False

    def match_job(data, event):
        plain = re.sub(rb"\x1b\[[0-9;]*m", b"", data)
        return re.findall(rb"distributed DDL " + event.encode() + rb"\s+ddl_id=(\d+)\s", plain)

    path = c.root / f"{a}.log"
    pos = path.stat().st_size
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(query, a, statement, timeout=120)
        with path.open("rb") as stream:
            stream.seek(pos)
            seen = bytearray()
            until = time.monotonic()+90
            while time.monotonic() < until:
                seen.extend(stream.read())
                if not before_publish and not checked_copy and match_job(seen, "copying"):
                    assert query(b, "SELECT id FROM moves WHERE v=20000")["rows"] == [[19999]]
                    query(b, "INSERT INTO side_work VALUES (1)")
                    try:
                        query(b, "UPDATE moves SET v=30000 WHERE id=19999")
                    except HttpError as e:
                        assert e.status == 409, e
                    else:
                        raise AssertionError("target write admitted during split")
                    checked_copy = True
                    log(stage="copy_admission", target_read=True, unrelated_write=True, target_write=409)
                ids = match_job(seen, phase)
                if ids:
                    job_id = ids[-1]
                    if before_publish:
                        time.sleep(0.05)
                    c.stop(a)
                    break
                if future.done():
                    raise AssertionError(("missed interruption", future.result()))
                time.sleep(0.002)
            else:
                raise AssertionError("no durable DDL phase observed")
        try:
            future.result()
        except (OSError, http.client.HTTPException):
            pass
        else:
            raise AssertionError("DDL finished before the interruption")
    start = time.monotonic()
    log(stage="router_killed", phase=phase, rows=count, ddl_id=int(job_id))
    if before_publish:
        # Also lose the in-memory registration and verify WAL recovery.
        c.stop(c.cells[0])
        c.primary(0)
    if old := clients.__dict__.pop(b, None):
        old.close()
    # Do not send a client request until background recovery finishes.
    survivor = c.root / f"{b}.log"
    eventually(lambda: job_id in match_job(survivor.read_bytes(), "reconciled"), timeout=40)
    recovered = time.monotonic()-start
    if before_publish:
        query(b, index, timeout=90)
    assert query(b, "SELECT COUNT(*),SUM(v) FROM moves")["rows"] == [[count, count*(count+1)//2]]
    for k in (0, 5000, 15999, 16000, count-1):
        assert query(b, f"SELECT id FROM moves WHERE v={k+1}")["rows"] == [[k]]
    if not before_publish:
        assert checked_copy
        assert query(b, "SELECT id FROM side_work")["rows"] == [[1]]
        parts = query(b, "SHOW PARTITIONS FROM moves")["rows"]
        assert len(parts) == 4 and any("right_p" in row and "cell-2" in row for row in parts), parts
    try:
        query(b, "INSERT INTO moves VALUES (30000,20000)")
    except HttpError as e:
        assert e.status == 409, e
    else:
        raise AssertionError("unique constraint lost")
    c.router(0)
    assert query(a, "SELECT id FROM moves WHERE v=20000")["rows"] == [[19999]]
    log(stage="automatic_recovery", seconds=round(recovered, 3), phase=phase, rows=count, ddl_id=int(job_id))


def main():
    if not __debug__:
        raise RuntimeError("run without python -O so assertions remain enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["drill", "stress", "ddl", "ddl-etcd"])
    parser.add_argument("--bin", required=True)
    parser.add_argument("--etcd", required=True)
    parser.add_argument("--rows", type=int, default=1048576)
    parser.add_argument("--requests", type=int, default=100000)
    parser.add_argument("--workers", type=int, default=32)
    parser.add_argument("--wal-retries", type=int, default=0, choices=range(7),
                        help="stress only: bounded retries of a WAL-rejected batch with its original key")
    args = parser.parse_args()
    if args.wal_retries and args.mode != "stress":
        parser.error("--wal-retries applies only to stress")
    with tempfile.TemporaryDirectory(prefix="simpledb-v20-") as tmp:
        c = Cluster(Path(tmp), args)
        try:
            c.start()
            {"drill": drill, "stress": stress, "ddl": interrupt_ddl, "ddl-etcd": interrupt_ddl}[args.mode](c)
        except Exception:
            for p in c.etcd:
                path = c.root / f"{p}.log"
                if path.exists():
                    with path.open() as stream:
                        recent = []
                        for line in stream:
                            try:
                                event = json.loads(line)
                            except ValueError:
                                continue
                            if event.get("level") in ("warn", "error", "fatal"):
                                recent.append({k: event[k] for k in ("ts", "msg", "took", "error") if k in event})
                                recent = recent[-4:]
                        log(stage="etcd_diagnostics", port=p, recent=recent)
            for p in c.routers:
                path = c.root / f"{p}.log"
                if path.exists():
                    print(path.read_text()[-1200:], flush=True)
            raise
        finally:
            c.close()


if __name__ == "__main__":
    main()

