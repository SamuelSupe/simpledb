"""Real S3-only failover. Destructive only to this script's disposable node volumes.
Use an exclusive test prefix and SIMPLEDB_DISPOSABLE_MINIO_PID (see native_strict).
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import uuid

from native_cluster import Cluster
from native_strict import pause_s3, private_after, wait_until, request

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "sdks/python"))
from simpledb_sdk.client import SimpleDbClient, GenerationMismatch


def command(exe, *args, fail=False, timeout=90):
    p = subprocess.run([exe, "cluster", *args], env={**os.environ, "RUST_LOG":"error",
                       "TOKIO_WORKER_THREADS":"2"}, capture_output=True, timeout=timeout)
    if fail:
        assert p.returncode != 0 and b"panicked" not in p.stderr, (args, p.stdout, p.stderr)
        return
    if p.returncode:
        raise AssertionError((args, p.stdout[-500:], p.stderr[-1200:]))
    return json.loads(p.stdout)


def digest(sql):
    return hashlib.sha256(json.dumps([sql, [], "default", False], separators=(",", ":")).encode()).hexdigest()


def covered(c, through=0, *, single_stream=False):
    st = c.status(1)
    if not st or len(st["streams"]) != len(c.cfg["streams"]):
        return False
    streams = st["streams"].values()
    # An idle stream does not advance visible_ts for another stream's write.
    visible = any if single_stream else all
    return visible(g["visible_ts"] >= through for g in streams) and all(
        g["publication"] and g["protected_index"] >= g["last_business"] and not g["pending_writes"]
        for g in streams)


def kill_all(c):
    for p in c.nodes.values():
        p.kill()
    for p in c.nodes.values():
        p.wait(10)
    c.nodes.clear()


def target_for(source, n=3):
    target = Cluster(source.exe, mode=source.cfg["dr"]["mode"], n=n, groups=len(source.cfg["streams"]))
    target.identity.update(source.identity)
    target.identity["generation"] += 1
    # Keep the public endpoint so a real old client encounters the successor.
    target.cfg["nodes"][0]["sql"] = source.cfg["nodes"][0]["sql"]
    target.file.write_text(json.dumps(target.cfg))
    return target


def isolation(plan, job):
    return dict(job_id=job, source=plan["source"]["identity"], manifest=plan["manifest"],
                authority="isolated CI process group and private object namespace",
                ingress_disabled=True, writers_disabled=True, publishers_disabled=True, deletes_disabled=True)


def restore(target, root, plan, job, race=False):
    def run(dest, tag, **kw):
        attestation = dest.dir / f"isolation-{tag}.json"
        data = isolation(plan, tag)
        data.update(kw)
        attestation.write_text(json.dumps(data))
        args = ["restore-native", "--source", root, "--job-id", tag, "--isolation", attestation, "--target", dest.file]
        return args

    command(target.exe, *run(target, job, publishers_disabled=False), fail=True)
    command(target.exe, *run(target, job, manifest="0"*64), fail=True)
    args = run(target, job)
    if race:
        other = Cluster(target.exe, mode=target.cfg["dr"]["mode"])
        other.identity.update(target.identity)
        other.cfg["nodes"][0]["sql"] = target.cfg["nodes"][0]["sql"]
        other.file.write_text(json.dumps(other.cfg))
        candidates = [(target, job, args), (other, str(uuid.uuid4()), None)]
        candidates[1] = (other, candidates[1][1], run(other, candidates[1][1]))
        with ThreadPoolExecutor(2) as pool:
            trials = [pool.submit(command, dest.exe, *a) for dest, _, a in candidates]
            winner = [i for i,trial in enumerate(trials) if not trial.exception()]
            assert len(winner)==1, [f.exception() for f in trials]
            target, job, args = candidates[winner[0]]
            report = trials[winner[0]].result()
            command(target.exe, *candidates[1-winner[0]][2], fail=True)
    else:
        report = command(target.exe, *args)
    assert command(target.exe, *args) == report, "restore retry changed manifest"
    command(target.exe, *run(target, str(uuid.uuid4())), fail=True)
    assert report["target"] == target.identity and report["plan"]["successor_job"]==job
    assert len(report["genesis"]) == len(target.cfg["streams"])+1
    assert all(v for v in report["tables"].values()), report["tables"]
    return target, report


def start_clients(stack, path, c, sql, lsn):
    # Never pass the recovery service's credentials to a client.
    base = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "LANG", "JAVA_HOME", "TMPDIR")}
    gate = c.dir/"resume"
    base.update(SIMPLEDB_DR_URL=c.cfg["nodes"][0]["sql"], SIMPLEDB_DR_LSN=str(lsn),
                SIMPLEDB_DR_DIGEST=digest(sql), SIMPLEDB_DR_RESUME=str(gate))
    programs = {
        "rust": [path/"rust", "--ignored", "--exact", "real_restore"],
        "go": [path/"go", "-test.run", "^TestRealRestore$"],
        "java": ["java", "-cp", path, "io.simpledb.sdk.NativeRestoreTest"],
        "typescript": ["node", "--test", Path(__file__).resolve().parents[3]/"sdks/typescript/test/native.test.ts"],
    }
    tasks = {}

    def stop(p):
        if p.poll() is None:
            p.kill()
            p.wait(10)

    def check(name, p, ready):
        if p.poll() is not None:
            raise AssertionError((name, "early exit", (c.dir/(name+".log")).read_text()))
        return ready.exists()

    for name, cmd in programs.items():
        ready = c.dir/(name+".ready")
        with (c.dir/(name+".log")).open("wb") as log:
            p = subprocess.Popen(cmd, env={**base, "SIMPLEDB_DR_READY": str(ready)}, stdout=log, stderr=log)
            stack.callback(stop, p)
            tasks[name] = (p, ready)
    wait_until(lambda: all(check(k, *v) for k, v in tasks.items()), 40)

    def resume():
        gate.touch()
        for name, (p, _) in tasks.items():
            if p.wait(45):
                raise AssertionError((name, (c.dir/(name+".log")).read_text()))
        print("Rust, Go, Java and TypeScript refused stale mutations and verified old receipts", flush=True)
    return resume


def drill(exe, mode, case, clients=None):
    with ExitStack() as stack:
        _drill(exe, mode, case, clients, stack)


def _drill(exe, mode, case, clients, stack):
    retire = case == "retire"
    c = Cluster(exe, mode=mode)
    root = c.cfg["dr"]["root"]
    url = c.cfg["nodes"][0]["sql"]
    rows = [[1,11],[11,21],[21,31]]
    sql = "INSERT INTO t VALUES(1,10),(11,20),(21,30)"
    tail = "UPDATE t SET v=v+100"
    tail_ack = None
    job = str(uuid.uuid4())
    with c, closing(c.connect()) as a, ThreadPoolExecutor(2) as pool:
        old = SimpleDbClient.native(url)
        a.sql("CREATE TABLE t(k INT PRIMARY KEY, v INT) PARTITION BY RANGE(k) "
              "(PARTITION a VALUES LESS THAN (10), PARTITION b VALUES LESS THAN (20),"
              "PARTITION c VALUES LESS THAN (40))")
        first = a.sql(sql, "same")
        tx = a.call("/v1/tx/begin", {})["tx_id"]
        a.sql("UPDATE t SET v=v+1", tx_id=tx)
        commit = last = a.call("/v1/tx/commit", {"tx_id":tx}, {"Idempotency-Key":"proof"})["commit_lsn"]
        assert old.query("SELECT k,v FROM t ORDER BY k").rows == rows
        resume = start_clients(stack, clients, c, sql, first["lsn"]) if clients else None
        raw = c.connect()
        binding = raw.binding
        raw.close()
        if retire:
            rid = str(uuid.uuid4())
            tail_ack = last = a.sql(tail,"tail")["lsn"]
            rows = [[k,v+100] for k,v in rows]
            cmd = ["retire-native", *c.args(1), "--job-id", rid, "--timeout-secs", "45"]
            with pause_s3():
                command(exe, *cmd[:-1], "1", fail=True, timeout=15)
            # Stopping the tool never rolls back the final-round decision.
            with subprocess.Popen([exe, "cluster", *cmd], stdout=subprocess.DEVNULL,
                                  env={**os.environ, "RUST_LOG":"error", "TOKIO_WORKER_THREADS":"2"}) as p:
                try:
                    wait_until(lambda: (s:=c.status(1)) and (s.get("recovery") or {}).get("retirement")==rid,30)
                finally:
                    if p.poll() is None:
                        p.kill()
                    p.wait(5)
            r = command(exe, *cmd)
            assert r["retirement"]==rid and command(exe,*cmd)==r
            command(exe,*cmd[:cmd.index(rid)],str(uuid.uuid4()),"--timeout-secs","3",fail=True)
            assert request(c,2,"/v1/query",{"sql":tail})[0]!=200
            kill_all(c)
        else:
            wait_until(lambda: covered(c, commit), 30)
            prior = command(exe,"inspect-archive","--source",root)
            with pause_s3():
                if mode=="balanced":
                    tail_ack = a.sql(tail,"tail")["lsn"]
                    tail_id = a.last_receipt
                    assert tail_ack > last
                    last = tail_ack
                else:
                    pending = pool.submit(request,c,2,"/v1/query",{"sql":tail},{"Idempotency-Key":"tail"})
                    wait_until(lambda: private_after(c, 1, commit), 20)
                    assert not pending.done()
                kill_all(c)
                if case == "catchup":
                    # Restart from the original volumes while S3 is still down.
                    # Check the write before retrying it, so a retry cannot hide loss.
                    rows = [[k, v+100] for k, v in rows]
                    for node in (1, 2, 3):
                        c.start(node)
                    c.wait()
                    for node in c.nodes:
                        with closing(c.connect(node)) as client:
                            assert client.sql("SELECT k,v FROM t ORDER BY k")["rows"] == rows
                            client.receipt(tail_id, tail_ack)
                    with closing(c.connect(2)) as client:
                        assert client.sql(tail, "tail")["lsn"] == tail_ack
                        assert client.last_receipt == tail_id
                        assert client.sql("SELECT k,v FROM t ORDER BY k")["rows"] == rows
            if case == "catchup":
                wait_until(lambda: covered(c, tail_ack), 45)
                kill_all(c)
            if mode=="strict":
                assert pending.exception(10) or pending.result()[0]!=200
        start = time.monotonic()
    target = target_for(c)
    for i in range(1,4):
        shutil.rmtree(c.dir/f"node-{i}")
    c.key.unlink()
    c.file.unlink()
    plan = command(exe,"inspect-archive","--source",root)
    assert plan["possible_unarchived_tail"]==(mode=="balanced" and not retire)
    if case == "destroy":
        assert plan["manifest"]==prior["manifest"]
    print("verified from S3",mode,case,plan["source"]["sequence"],plan["protected_delta"],flush=True)
    target, report = restore(target, root, plan, job, race=case=="destroy")
    with target, closing(target.connect(3)) as b:
        elapsed = time.monotonic()-start
        if resume:
            resume()
        try:
            old.query(tail, idempotency_key="old")
            raise AssertionError("old generation accepted")
        except GenerationMismatch:
            pass
        for path, body in [("/v1/query",{"sql":tail,"min_lsn":last}),("/v1/tx/commit",{"tx_id":tx})]:
            conn=http.client.HTTPConnection("127.0.0.1",target.port(1),timeout=10)
            conn.request("POST",path,json.dumps(body),{**binding,"Content-Type":"application/json"})
            r=conn.getresponse()
            assert r.status==409 and json.loads(r.read())["error"]["code"]=="GENERATION_MISMATCH"
            conn.close()
        current = SimpleDbClient.native(url)
        assert current.last_lsn==0
        rec=current.lookup_receipt(old.cluster_identity,"query","same",digest(sql))
        assert rec["source_lsn"]==first["lsn"] and current.last_lsn==0
        proof = current.lookup_receipt(old.cluster_identity,"tx_commit","proof",
            hashlib.sha256(json.dumps(tx).encode()).hexdigest())
        assert proof["state"] == "found" and proof["source_lsn"] == commit, proof
        recovered = current.lookup_receipt(old.cluster_identity,"query","tail",digest(tail))
        assert recovered["state"] == ("unknown" if case == "destroy" else "found"), recovered
        if recovered["state"] == "found":
            assert recovered["source_lsn"] == tail_ack
        actual = b.sql("SELECT k,v FROM t ORDER BY k")["rows"]
        tail_visible = actual == [[1,111],[11,121],[21,131]]
        assert actual == rows and tail_visible == (recovered["state"] == "found"), actual
        assert b.sql("SELECT k,v FROM t ORDER BY k",as_of_lsn=first["lsn"])["rows"]==[[1,10],[11,20],[21,30]]
        changed=b.sql("UPDATE t SET v=v+1","same")
        assert changed["lsn"]>=plan["source"]["limits"]["timestamp"] and changed["lsn"]>last
        assert b.sql("UPDATE t SET v=v+1","same")["lsn"]==changed["lsn"]
        assert current.lookup_receipt(old.cluster_identity,"query","same",digest(sql))==rec
        b.sql("CREATE TABLE after_restore(k INT PRIMARY KEY)")
        wait_until(lambda:covered(target),30)
        active=command(exe,"inspect-archive","--source",target.cfg["dr"]["root"])
        assert active["source"]["identity"]==target.identity
    with target, closing(target.connect(2)) as b:
        assert b.sql("SELECT k,v FROM t ORDER BY k")["rows"]==[[k,v+1] for k,v in rows]
        assert "after_restore" in str(b.sql("SHOW TABLES"))
    print(json.dumps(dict(mode=mode,case=case,retirement=retire,rto_seconds=round(elapsed,3),
        tail_ack=tail_ack is not None, tail_visible=tail_visible, tail_lookup=recovered["state"],
        confirmed_lost=int(tail_ack is not None and not tail_visible),
        unknown=int(tail_ack is None and recovered["state"]=="unknown"),
        protected_delta=plan["protected_delta"],manifest=plan["manifest"],
        transactions=plan["transactions"],copied_bytes=report["copied_sst_bytes"])),flush=True)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("exe")
    p.add_argument("--mode",choices=["strict","balanced"])
    p.add_argument("--clients",type=Path,help="directory with prebuilt SDK tests, see docs/NATIVE_CLUSTER.md")
    p.add_argument("--case",choices=["retire","destroy","catchup"],
                   help="catchup tests Balanced acknowledgements across an offline restart and subsequent S3-only restore")
    args=p.parse_args()
    if args.case == "catchup" and args.mode == "strict":
        p.error("catchup requires Balanced acknowledgements during an S3 outage")
    for mode in ([args.mode] if args.mode else ["balanced","strict"]):
        cases = ["destroy", "retire"]
        if mode == "balanced":
            cases.append("catchup")
        for case in cases:
            if args.case is None or case == args.case:
                drill(args.exe, mode, case, clients=args.clients)
