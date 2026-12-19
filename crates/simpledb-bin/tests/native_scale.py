"""Exercise the native placement controller through its authenticated CLI."""
import argparse
import concurrent.futures
import contextlib
import json
import os
import signal
import subprocess
import threading
import time
import uuid

from native_cluster import Cluster, ports
from native_bench import boundaries, placement, request


def manage(c, *args, fail=False):
    cmd = [c.exe, "cluster", "membership", *c.args(c.sponsor), *map(str, args)]
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=24,
                       env={**os.environ, "TOKIO_WORKER_THREADS": "2", "RUST_LOG": "error"})
    if fail:
        assert p.returncode, cmd
        return p.stderr
    if p.returncode:
        raise RuntimeError((args, p.stderr[-500:]))
    return json.loads(p.stdout)


def status(c, job=None):
    return manage(c, "status", *(["--job-id", job] if job else []))


def revision(report):
    return report["directory"]["fleet"]["revision"]


def phase(job):
    p = job["phase"]
    return next(iter(p)) if isinstance(p, dict) else p


def wait_for(c, id, until=("Completed", "Cancelled"), timeout=150, observe=None):
    last, changed = None, time.monotonic()
    r = {"blocked": "no status reply"}
    while time.monotonic() < changed + timeout:
        for i, proc in c.nodes.items():
            if proc.poll() is not None:
                raise RuntimeError(f"node {i} exited; inspect {c.dir}/node-{i}.log")
        try:
            r = status(c, id)
        except RuntimeError:
            time.sleep(.2)
            continue
        j = r["job"]
        assert j and j["request"]["job"] == id
        now = (revision(r), phase(j), len(j["completed"]))
        if observe:
            observe(r)
        if last != now:
            with (c.dir / "observations.jsonl").open("a") as f:
                print(json.dumps(r, separators=(",", ":")), file=f)
            print("job", id[:8], now, "of", len(j["changes"]), flush=True)
            last, changed = now, time.monotonic()
        if phase(j) in until:
            return r
        if j["finished"]:
            raise AssertionError(j)
        time.sleep(.11)
    raise TimeoutError((last, r["blocked"], c.dir))


def submit(c, name, *params):
    id = str(uuid.uuid4())
    rev = revision(status(c))
    args = (name, "--job-id", id, "--revision", rev, *params)
    preview = manage(c, *args, "--preview")
    assert revision(preview) == rev
    report = manage(c, *args)
    j = report["job"]
    assert j["request"]["job"] == id
    assert [(m["group"], m["to"]) for m in preview["job"]["changes"]] == [
        (m["group"], m["to"]) for m in j["changes"]]
    assert manage(c, *args)["job"]["accepted"] == j["accepted"]
    return id


def add(c, i, interrupt=False, zone=None):
    prior = len(status(c)["directory"]["nodes"])
    a, b = ports(2)
    n = dict(id=i, host=f"host-{i-1}", zone=zone or f"az-{i-1}", store_id=str(uuid.uuid4()),
             internal=f"http://127.0.0.1:{a}", sql=f"http://127.0.0.1:{b}")
    member = c.dir / f"{i}.json"
    member.write_text(json.dumps(n))
    c.cfg["nodes"].append(n)
    (c.dir / "contacts.json").write_text(json.dumps(c.cfg["nodes"]))
    id = submit(c, "join", "--member", member)
    other = manage(c, "drain", "--target", c.sponsor, "--job-id", id,
                   "--revision", 1, fail=True)
    assert "identity reused" in other, other
    print("authorized", i, id)
    c.start(i, joining=True)
    if interrupt:
        wait_for(c, id, until=("Adding", "Catching", "Promoting", "Joint", "Verifying"))
        c.stop(i, kill=True)
        if getattr(c, "failover", False):
            old = leader(c)
            c.stop(old, kill=True)
            deadline = time.monotonic()+20
            while True:
                try:
                    replacement = leader(c)
                    break
                except RuntimeError:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(.1)
            assert old != replacement
            print("M changed during join", old, replacement)
            c.start(old)
        time.sleep(.5)
        c.start(i)
    r = wait_for(c, id)
    assert r["job"]["phase"] == "Completed"
    assert len(r["directory"]["nodes"]) == prior+1
    with contextlib.closing(c.connect(i)) as a:
        a.sql("SELECT 1")
    return r


def remove(c, i):
    instance = c.status(i)["instance"]
    id = submit(c, "drain", "--target", i)
    def pause(r):
        j = r["job"]
        if not getattr(c, "pause_publisher", False) or phase(j) not in ("Promoting", "Joint", "Verifying"):
            return
        if j["changes"][len(j["completed"])]["group"] != 1:
            return
        pid = int(os.environ["SIMPLEDB_DISPOSABLE_MINIO_PID"])
        assert pid > 1
        os.kill(pid, signal.SIGSTOP)
        try:
            # A slow move alone cannot demonstrate that the final proof is
            # required. Observe the blocked drain after the last vote moves.
            deadline = time.monotonic() + 20
            pending = None
            while time.monotonic() < deadline:
                time.sleep(.12)
                try:
                    pending = status(c, id)
                except RuntimeError:
                    continue  # M can be transferring leadership here.
                job = pending["job"]
                assert not job["stop"] and not job["finished"], job
                if (phase(job) == "Finalizing" and len(job["completed"]) == len(job["changes"])
                        and "object store pending" in (pending["blocked"] or "")):
                    print("publisher outage", phase(job), pending["blocked"], flush=True)
                    break
            else:
                raise TimeoutError(("did not observe publisher gate", pending))
        finally:
            os.kill(pid, signal.SIGCONT)
        c.pause_publisher = False

    r = wait_for(c, id, observe=pause)
    cert = r["job"]["stop"]
    assert cert["instance"] == instance
    assert cert["node"] == i and cert["store"] == c.cfg["nodes"][i-1]["store_id"]
    assert cert["job"] == id and cert["identity"] == c.identity
    assert all(i not in p["peers"].values() for p in r["directory"]["placements"].values())
    # Once removed, i may already be rejected by authenticated peer RPC.
    with contextlib.closing(c.connect(i)) as old:
        old.request("GET", "/v1/ready")
        ready = old.getresponse()
        ready.read()
        assert ready.status == 503, ready.status
    c.stop(i)
    return r


def leader(c):
    for i in c.nodes:
        info = c.status(i)
        if info and any(s["group"] == 1 and s["peer"] == s["leader"] for s in info["groups"]):
            return i
    raise RuntimeError("no M leader")


def verify(c, report, timeout=25):
    """Every stable vote must be confirmed by the process that owns it."""
    d = report["directory"]
    expected = {(int(g), int(p)): n for g, r in d["placements"].items()
                for p, n in r["peers"].items()}
    assert len(expected) == 3 * (len(c.cfg["streams"]) + 1)
    assert all(len(set(p["peers"].values())) == 3 and p["epoch"] == 1
               for p in d["placements"].values())
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        actual = {}
        active = True
        for n in c.nodes:
            r = c.status(n)
            if not r or not r["sql_ready"] or r["revision"] < revision(report):
                active = False
                break
            for s in r["groups"]:
                if (s["learners"] or s["outgoing"] or s["fault"] or not s["leader"]
                        or sorted(s["voters"]) != sorted(map(int, d["placements"][str(s["group"])]["peers"]))):
                    active = False
                actual[(s["group"], s["peer"])] = n
        if active and actual == expected:
            return
        time.sleep(.2)
    raise AssertionError((actual, expected))


def cancel(c, node):
    with contextlib.closing(c.connect(node)) as session:
        tx = session.call("/v1/tx/begin", {})["tx_id"]
        session.sql("SELECT count(*) FROM online", tx_id=tx)
        job = submit(c, "drain", "--target", node)
        report = wait_for(c, job, until=("Draining",))
        time.sleep(.4)
        assert not c.status(node)["sql_ready"]
        rev = revision(report)
        assert "another placement" in manage(c, "drain", "--target", c.sponsor,
                    "--revision", rev, "--job-id", uuid.uuid4(), fail=True)
        manage(c, "cancel", "--job-id", job, "--revision", rev)
        r = wait_for(c, job, until=("Cancelled",))
        assert r["job"]["stop"] is None and not r["job"]["reserved"]
        verify(c, r)
        session.call("/v1/tx/rollback", {"tx_id": tx})
        session.sql("SELECT 1")
    # Exercise cancellation of an already dispatched learner. If Joint
    # wins the race, this move must finish and later moves must not start.
    job = submit(c, "drain", "--target", node)
    phases = ("Adding", "Catching", "Promoting", "Joint", "Verifying")
    while True:
        r = wait_for(c, job, until=phases)
        try:
            manage(c, "cancel", "--job-id", job, "--revision", revision(r))
            break
        except RuntimeError as e:
            if "another scheduler" not in str(e):
                raise
    cancelled = wait_for(c, job, until=("Cancelled",))
    assert not cancelled["job"]["stop"] and not cancelled["job"]["reserved"]
    verify(c, cancelled)
    for m in cancelled["job"]["changes"][len(cancelled["job"]["completed"]):]:
        assert str(m["to"]) not in cancelled["directory"]["placements"][str(m["group"])]["peers"]


class Ledger:
    def __init__(self, c):
        self.c = c
        self.g = len(c.cfg["streams"])
        self.quit = threading.Event()
        self.records = []
        self.retry = []
        self.attempts = []
        self.reads = 0
        with contextlib.closing(c.connect(c.sponsor)) as a:
            self.layout = placement(c, a, "online", boundaries(1000000*self.g, self.g), True)

    def write(self):
        with contextlib.closing(self.c.connect(self.c.sponsor)) as a:
            while not self.quit.is_set():
                i = len(self.records)
                ks = [1000000*(i % self.g)+i]
                if i % 5 == 0 and self.g > 1:
                    ks.append(1000000*((i+1) % self.g)+i)
                stmt = "INSERT INTO online VALUES " + ",".join(f"({k},{7*k})" for k in ks)
                token = f"online-{i}"
                deadline = time.monotonic()+70
                while True:
                    sent = time.monotonic()
                    state, lsn, why = request(a, stmt, "write", ks, token)
                    self.attempts.append((i, "write", sent, time.monotonic(), state, len(ks)))
                    if state == "ok":
                        break
                    if state == "mismatch" or time.monotonic() > deadline:
                        raise RuntimeError((i, state, why))
                    self.retry.append((i, state, why))
                    time.sleep(.03)
                self.records.append((ks, stmt, token, lsn))
                if i % 4 == 0:
                    deadline = time.monotonic()+30
                    sent = time.monotonic()
                    while True:
                        try:
                            r = a.sql(f"SELECT v FROM online WHERE id={ks[-1]}", min_lsn=lsn)
                            break
                        except AssertionError as e:
                            if time.monotonic() > deadline or "1205" not in str(e):
                                raise
                            time.sleep(.03)
                    assert r["rows"] == [[ks[-1]*7]], r
                    self.reads += 1
                    self.attempts.append((i, "read", sent, time.monotonic(), "ok", 1))
                time.sleep(.02)

    def check(self):
        expected = sorted([k, k*7] for ks, *_ in self.records for k in ks)
        assert len(expected) >= self.g
        with contextlib.closing(self.c.connect(self.c.sponsor)) as a:
            actual = a.sql("SELECT id,v FROM online ORDER BY id")["rows"]
            assert actual == expected, (len(actual), len(expected))
            for _, stmt, token, lsn in self.records[::max(1, len(self.records)//16)]:
                assert a.sql(stmt, token)["lsn"] == lsn
        (self.c.dir / "ledger.json").write_text(json.dumps(dict(records=self.records, retries=self.retry, reads=self.reads, attempts=self.attempts)))
        print("verified", len(self.records), "writes", len(expected), "rows",
              self.reads, "causal reads", len(self.retry), "same-key retries", self.retry[:2], flush=True)


def run(c):
    m = leader(c)
    c.sponsor = next(i for i in c.nodes if i != m)
    print("sponsor", c.sponsor, "initial M leader", m)
    ledger = Ledger(c)
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        worker = pool.submit(ledger.write)
        try:
            verify(c, status(c))
            for fn, n in [(add, 4), (add, 5), (remove, m), (remove, 5)]:
                before = len(ledger.records)
                start = time.monotonic()
                r = fn(c, n, interrupt=True) if n == 4 else fn(c, n)
                verify(c, r)
                if worker.done():
                    worker.result()
                print("stable", len(c.nodes), "nodes", len(r["job"]["changes"]), "moves",
                      len(ledger.records)-before, "writes", round(time.monotonic()-start, 3), "s")
                assert len(ledger.records) > before
                if fn == add and n == 5:
                    cancel(c, n)
        finally:
            ledger.quit.set()
        worker.result()
    ledger.check()
    if getattr(c, "replace_seeds", False):
        another = next(n for n in c.nodes if n != c.sponsor and n < 4)
        for new, old in [(6, another), (7, c.sponsor)]:
            verify(c, add(c, new))
            if old == c.sponsor:
                c.sponsor = new
            verify(c, remove(c, old))
        assert min(c.nodes) > 3
        print("all original seeds removed", list(c.nodes))
    err = manage(c, "drain", "--target", c.sponsor, "--job-id", uuid.uuid4(),
                 "--revision", revision(status(c)), fail=True)
    assert "three other active" in err, err
    current = list(c.nodes)
    for i in current:
        c.stop(i, kill=True)
    for i in current:
        c.start(i)
    c.wait()
    r = status(c)
    verify(c, r)
    print("cold restart", current, revision(r))
    ledger.check()
    plan = subprocess.run([c.exe, "cluster", "retire-native", *c.args(c.sponsor),
                           "--job-id", str(uuid.uuid4()), "--timeout-secs", "60"],
                          capture_output=True, timeout=75, text=True,
                          env={**os.environ, "RUST_LOG": "error", "TOKIO_WORKER_THREADS": "2"})
    assert plan.returncode == 0, plan.stderr
    proof = json.loads(plan.stdout)
    assert proof["retirement"] and not proof["unresolved_prepares"]
    print("retired", proof["manifest"], "verified archive")


if __name__ == "__main__":
    args = argparse.ArgumentParser()
    args.add_argument("binary")
    args.add_argument("--mode", default="balanced", choices=["balanced", "strict"])
    args.add_argument("--groups", default=3, type=int)
    args.add_argument("--failover", action="store_true")
    args.add_argument("--replace-seeds", action="store_true")
    args.add_argument("--pause-publisher", action="store_true",
                      help="requires an explicitly disposable test MinIO PID")
    a = args.parse_args()
    if a.groups == 1:
        with Cluster(a.binary, mode=a.mode, groups=1, n=5) as c:
            c.sponsor = 5
            verify(c, status(c))
            assert not c.status(5)["groups"] and not c.status(4)["groups"]
            with contextlib.closing(c.connect(4)) as session:
                session.sql("CREATE TABLE remote_only(id INT PRIMARY KEY)")
                insert = session.sql("INSERT INTO remote_only VALUES (7)", "remote")
            with contextlib.closing(c.connect(5)) as session:
                assert session.sql("SELECT id FROM remote_only", min_lsn=insert["lsn"])["rows"] == [[7]]
            print("five SQL entry points, three votes, one data leader")
    else:
        with Cluster(a.binary, mode=a.mode, groups=a.groups) as c:
            c.failover = a.failover
            c.replace_seeds = a.replace_seeds
            c.pause_publisher = a.pause_publisher
            run(c)
            assert not c.pause_publisher, "did not observe a Meta handoff"
