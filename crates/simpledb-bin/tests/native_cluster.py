"""Native Multi-Raft process harness. Requires a private S3 prefix and the unified simpledb binary."""

import contextlib
import hashlib
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import uuid

from native_tpch import Tpch, keys, query as tpch_query


def ports(n):
    with contextlib.ExitStack() as stack:
        socks = [stack.enter_context(socket.socket()) for _ in range(n)]
        for sock in socks:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in socks]


class BoundConnection(http.client.HTTPConnection):
    def __init__(self, port, identity=None, timeout=120):
        super().__init__("127.0.0.1", port, timeout=timeout)
        self.stale=False
        super().request("GET", "/v1/identity")
        r = super().getresponse()
        self.identity = json.loads(r.read())
        if r.status != 200 or (identity is not None and self.identity != identity):
            raise RuntimeError("unexpected discovery identity")
        self.binding = {
            "X-DB-Cluster-UUID": self.identity["cluster_uuid"],
            "X-DB-Generation": str(self.identity["generation"]),
        }
        self.check(r)

    def check(self, r):
        if any(r.getheader(k) != v for k, v in self.binding.items()):
            self.stale=True
            self.close()
            raise RuntimeError("unexpected response identity")

    def request(self, method, url, body=None, headers=None, **kwargs):
        if self.stale:
            raise RuntimeError("stale generation")
        self.last_receipt = None
        super().request(method, url, body, {**(headers or {}), **self.binding}, **kwargs)

    def getresponse(self):
        r = super().getresponse()
        self.check(r)
        self.last_receipt = r.getheader("X-SimpleDB-Tx-Id")
        return r

    def receipt(self, key, lsn):
        self.request("GET","/v1/tx/status/"+key)
        r=self.getresponse()
        result=json.loads(r.read())
        assert (r.status==200 and result["tx_id"]==key and result["status"]=="committed"
                and result["commit_lsn"]==lsn), (key,lsn,result)

    def call(self, path, data, headers=None, status=200):
        self.request("POST", path, json.dumps(data), {"Content-Type": "application/json", **(headers or {})})
        r = self.getresponse()
        body = r.read()
        if r.status == 409 and json.loads(body).get("error", {}).get("code") == "GENERATION_MISMATCH":
            self.stale = True
            self.close()
            raise RuntimeError(("stale generation", self.identity, (headers or {}).get("Idempotency-Key")))
        if status != r.status:
            # The error body can name an internal job. Keep the public receipt
            # for a read-only status check after reopening the original volumes.
            if self.last_receipt and r.getheader("X-SimpleDB-Outcome")=="unknown":
                print("Unknown commit, X-SimpleDB-Tx-Id",self.last_receipt,flush=True)
            raise AssertionError((path, status, r.status, body[:1024]))
        return json.loads(body)

    def sql(self, text, key=None, **kwargs):
        headers = {} if key is None else {"Idempotency-Key": key}
        return self.call("/v1/query", {"sql": text, **kwargs}, headers)


class NativeTpch(Tpch):
    def __init__(self, port, out, identity, **kwargs):
        super().__init__(port, out, **kwargs)
        self.identity = identity

    def connect(self):
        return BoundConnection(self.port, self.identity)


    def insert_chunk(self, client, sql):
        return load_chunk(client, sql)

    def audit(self, phase):
        """Verify each real range against the oracle, including both PK columns."""
        import duckdb

        report = {}
        totals = {stream: 0 for stream in self.streams}
        with contextlib.closing(self.connect()) as client, duckdb.connect(str(self.db), read_only=True) as ref:
            for name, spec in self.schema().items():
                pk = keys[name].split(",")
                first = pk[0]
                # SQL arithmetic remains within signed BIGINT on SF1.
                terms = ["count(*)", f"min({first})", f"max({first})"]
                terms.extend(f"sum({key})" for key in pk)
                terms.append(f"sum(CAST({first} AS BIGINT) * ({pk[-1]} % 997))")
                place = sorted(client.sql("SHOW PARTITIONS FROM " + name)["rows"], key=lambda p: int(p[0]))
                edges = [spec["expected"][1], *spec["bounds"], 2147483647]
                if len(place) != len(edges) - 1 or any(p[3] != "Active" for p in place):
                    raise AssertionError((name, place))
                parts = []
                for p, lo, hi in zip(place, edges, edges[1:]):
                    sql = f"SELECT {','.join(terms)} FROM {name} WHERE {first}>={lo} AND {first}<{hi}"
                    expected = list(ref.execute(sql).fetchone())
                    raw = client.sql(sql)["rows"][0]
                    actual = [int(x) if x is not None else None for x in raw]
                    if actual != expected:
                        raise AssertionError((name, p, actual, expected))
                    totals[p[2]] += actual[0]
                    parts.append(dict(placement=p, lo=lo, hi=hi, summary=actual))
                report[name] = parts
        self.save(phase + "-buckets.json", dict(tables=report, per_stream=totals))
        expected_rows = sum(t["expected"][0] for t in self.schema().values())
        if min(totals.values()) == 0 or sum(totals.values()) != expected_rows:
            raise AssertionError(totals)
        print(phase, "verified ranges", totals, flush=True)


def load_chunk(client, sql):
    """Retry a load only with its original key, never under a new identity."""
    key = "load-" + hashlib.sha256(sql.encode()).hexdigest()
    for attempt in range(65):
        r = tpch_query(client, sql, {"Idempotency-Key": key})
        if "error" not in r:
            return r
        if client.stale or r.get("http") not in (None, 0, 500, 503, 504) and "1180" not in r["error"]:
            break
        if attempt >= 9 and not any(s in r["error"] for s in (
                "write backpressure active", "primary writer was fenced by a newer epoch")):
            break
        if attempt in (0, 9, 29, 49):
            print("load retry", key, attempt+1, r["error"][:150], flush=True)
        time.sleep(min(.1 * 2**attempt, 2))
    raise RuntimeError((key, r))


class Cluster:
    def __init__(self, exe, work=None, mode="balanced", n=3, groups=3, auth=None):
        self.exe = Path(exe).resolve(strict=True)
        self.dir = Path(work or tempfile.mkdtemp(prefix="simpledb-native-"))
        self.dir.mkdir(parents=True, exist_ok=True)
        self.file = self.dir / "cluster.json"
        self.key = self.dir / "peer.key"
        self.auth = auth
        self.nodes = {}
        if self.file.exists():
            self.cfg = json.loads(self.file.read_text())
        else:
            bind = ports(n * 2)
            self.cfg = {
                "bootstrap_id": str(uuid.uuid4()),
                "identity": {"cluster_uuid": str(uuid.uuid4()), "generation": 1},
                "nodes": [
                    dict(id=i+1, host=f"host-{i}", zone=f"az-{i%3}", store_id=str(uuid.uuid4()),
                         internal=f"http://127.0.0.1:{bind[i]}", sql=f"http://127.0.0.1:{bind[n+i]}")
                    for i in range(n)
                ],
                "meta": [1,2,3],
                "streams": {f"ls-{g}": [(g+j)%n+1 for j in range(3)] for g in range(groups)},
                "dr": {"mode": mode, "root": os.environ["SIMPLEDB_TEST_S3"].rstrip("/")+"/"+uuid.uuid4().hex},
                "default_cell": "ls-0",
            }
            self.file.write_text(json.dumps(self.cfg, indent=2))
            with self.key.open("xb") as f:
                os.fchmod(f.fileno(), 0o600)
                f.write(os.urandom(32))
        self.identity = self.cfg["identity"]
        print("cluster", self.dir, self.identity, flush=True)

    def port(self, i):
        return int(self.cfg["nodes"][i-1]["sql"].rsplit(":",1)[1])

    def connect(self, i=1):
        return BoundConnection(self.port(i), self.identity)

    def args(self, i):
        args = ["--file", self.file, "--node-id", str(i), "--peer-key", self.key]
        contacts = self.dir / "contacts.json"
        if contacts.is_file():
            args.extend(["--contacts", contacts])
        return args

    def status(self, i):
        p = subprocess.run([self.exe, "cluster", "native-status", *self.args(i)],
                           capture_output=True, timeout=8, env={**os.environ, "TOKIO_WORKER_THREADS": "2"})
        if p.returncode == 0:
            return json.loads(p.stdout)

    def start(self, i, joining=False):
        assert i not in self.nodes
        store = self.dir / f"node-{i}"
        cmd = [self.exe, "server", *self.args(i), "--store", store]
        if self.auth:
            cmd += ["--auth",self.auth]
        if joining:
            cmd.append("--join")
        elif not store.exists():
            cmd.append("--bootstrap")
        if wrapper := getattr(self, "process_wrapper", None):
            cmd = [*wrapper(i), *cmd]
        if group := os.environ.get("SIMPLEDB_TEST_CGROUP"):
            # Join before exec so helper threads cannot escape the configured limits.
            join = os.environ.get("SIMPLEDB_CGROUP_JOIN")
            if join:
                cmd = [join, group+str(i), *cmd]
            else:
                cmd = ["sh", "-c", 'echo $$ > "$1/cgroup.procs" || exit 1; shift; exec "$@"',
                       "launch", group+str(i), *cmd]
        env = {**os.environ, "TOKIO_WORKER_THREADS": "4", "RAYON_NUM_THREADS": "4"}
        with (self.dir / f"node-{i}.log").open("ab") as log:
            self.nodes[i] = subprocess.Popen(cmd, env=env, stdout=log, stderr=subprocess.STDOUT)

    def wait(self, timeout=90):
        end = time.monotonic()+timeout
        ready = set()
        while time.monotonic() < end:
            for i,p in self.nodes.items():
                if p.poll() is not None:
                    raise RuntimeError(f"node {i} failed, see {self.dir}/node-{i}.log")
                if i not in ready:
                    s = self.status(i)
                    if s and s["sql_ready"]:
                        self.connect(i).close()
                        ready.add(i)
            if set(self.nodes)==ready:
                return
            time.sleep(.15)
        raise TimeoutError(f"pending {set(self.nodes)-ready} in {self.dir}")

    def stop(self, i, kill=False):
        p = self.nodes.pop(i)
        p.kill() if kill else p.terminate()
        try:
            p.wait(timeout=12)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()

    def __enter__(self):
        try:
            for i in range(1,len(self.cfg["nodes"])+1):
                self.start(i)
            self.wait()
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *_):
        for p in self.nodes.values():
            p.terminate()
        for i in list(self.nodes):
            self.stop(i)


def smoke(c):
    a,b=c.connect(1),c.connect(2)
    for wrong in ({}, {**a.binding, "X-DB-Generation":"2"}):
        raw = http.client.HTTPConnection("127.0.0.1", c.port(1), timeout=5)
        raw.request("POST","/v1/query",'{"sql":"INVALID","min_lsn":999999}',wrong)
        r=raw.getresponse()
        assert r.status==409 and json.loads(r.read())["error"]["code"]=="GENERATION_MISMATCH"
        raw.close()
    a.sql("CREATE TABLE t (k INT PRIMARY KEY, v INT) PARTITION BY RANGE(k) "
          "(PARTITION a VALUES LESS THAN (10),PARTITION b VALUES LESS THAN (20),"
          "PARTITION c VALUES LESS THAN (100))")
    assert len(b.sql("SHOW PARTITIONS FROM t")["rows"])==3
    insert="INSERT INTO t VALUES(1,1),(11,2),(21,3)"
    first=a.sql(insert,"first")
    first_id=a.last_receipt
    print("first",first,flush=True)
    assert first["rows_affected"]==3 and first["lsn"]==b.sql(insert,"first")["lsn"]
    assert first_id and b.last_receipt==first_id
    b.receipt(first_id, first["lsn"])
    digest=hashlib.sha256(json.dumps([insert,[],"default",False],separators=(",",":")).encode()).hexdigest()
    rec=b.call("/v1/recovery/lookup",dict(source=c.identity,scope="query",key="first",digest=digest))
    assert rec["result"]["lsn"]==first["lsn"] and rec["result"]["rows_affected"]==3
    begin=a.call("/v1/tx/begin",{})["tx_id"]
    a.sql("UPDATE t SET v=v+1 WHERE k=1",tx_id=begin)
    a.sql("INSERT INTO t VALUES(25,4)",tx_id=begin)
    assert b.sql("SELECT v FROM t WHERE k=1")["rows"]==[[1]]
    commit=a.call("/v1/tx/commit",{"tx_id":begin},{"Idempotency-Key":"commit"})
    print("commit",commit,flush=True)
    rows = b.sql("SELECT k,v FROM t ORDER BY k")["rows"]
    assert rows == [[1,2],[11,2],[21,3],[25,4]], rows
    agg = b.sql("SELECT sum(v) FROM t")["rows"]
    assert int(agg[0][0])==11, agg
    assert b.sql("SELECT v FROM t WHERE k=1",as_of_lsn=first["lsn"])["rows"]==[[1]]
    q=dict(scope="tx_commit",key="commit",source=c.identity,
           digest=hashlib.sha256(json.dumps(begin).encode()).hexdigest())
    receipt=b.call("/v1/recovery/lookup",q)
    assert receipt["state"]=="found" and receipt["source_lsn"]==commit["commit_lsn"]
    assert receipt["result"]["commit_lsn"]==commit["commit_lsn"]
    b.call("/v1/recovery/lookup",{**q,"digest":"0"*64},status=400)
    assert b.call("/v1/recovery/lookup",{**q,"key":"absent"})["state"]=="unknown"
    st=b.call("/v1/prepare",{"sql":"SELECT sum(v) FROM t WHERE k > ?"},status=201)
    assert int(b.call("/v1/execute",{"stmt_id":st["stmt_id"],"params":[10]})["rows"][0][0]) == 9
    b.request("POST","/v1/query/stream",json.dumps({"sql":"SELECT k,v FROM t"}),
              {"Content-Type":"application/json"})
    stream=b.getresponse()
    lines=list(map(json.loads,stream.read().splitlines()))
    assert stream.status==200 and "columns" in lines[0] and sorted(lines[1:])==rows,lines
    tx=a.call("/v1/tx/begin",{})["tx_id"]
    assert a.sql("SELECT v FROM t WHERE k=1",tx_id=tx)["rows"]==[[2]]
    b.sql("UPDATE t SET v=7 WHERE k=1","update")
    assert a.sql("SELECT v FROM t WHERE k=1",tx_id=tx)["rows"]==[[2]]
    a.call("/v1/tx/rollback",{"tx_id":tx})
    assert a.sql("SELECT v FROM t WHERE k=1")["rows"]==[[7]]
    script="UPDATE t SET v=v+1 WHERE k=1; SELECT v FROM t WHERE k=1; UPDATE t SET v=v-1 WHERE k=1"
    original=a.sql(script,"script")
    assert original["results"][1]["rows"]==[[8]]
    assert original["results"][0]["lsn"] < original["results"][2]["lsn"]
    assert b.sql(script,"script")==original
    digest=hashlib.sha256(json.dumps([script,[],"default",False],separators=(",",":")).encode()).hexdigest()
    rec=b.call("/v1/recovery/lookup",dict(source=c.identity,scope="query",key="script",digest=digest))
    assert rec["source_lsn"]==original["lsn"] and rec["result"]==original
    a.sql("ALTER TABLE t ADD COLUMN z INT DEFAULT 5")
    assert b.sql("SELECT v,z FROM t WHERE k=1")["rows"]==[[7,5]]
    b.sql("CREATE TABLE counters (k INT AUTO_INCREMENT PRIMARY KEY, v INT) AUTO_INCREMENT=25")
    assert a.sql("INSERT INTO counters(v) VALUES(1)")["last_insert_id"]==25
    assert b.sql("INSERT INTO counters(v) VALUES(2)")["last_insert_id"]>25
    a.sql("DROP TABLE counters")
    # Server-generated status IDs must resolve through another entrance,
    # even when the request key and the row live on different data groups.
    cases={}
    for i in range(31,43):
        result=a.sql(f"INSERT INTO t(k,v) VALUES({i},{i})",f"named-{i}" if i%2 else None)
        assert a.last_receipt and uuid.UUID(hex=a.last_receipt).version==4
        assert a.last_receipt not in cases
        cases[a.last_receipt]=result["lsn"]
        b.receipt(a.last_receipt,result["lsn"])
    fixed="client-specified-identifier"
    batch=a.call("/v1/tx/batch",{"statements":[{"sql":"INSERT INTO t(k,v) VALUES(46,80)"}]},
                 {"X-SimpleDB-Tx-Id":fixed})
    assert a.last_receipt==fixed
    cases[fixed]=batch["commit_lsn"]
    a.close()
    b.close()
    victim = next(g["leader"] for g in c.status(1)["groups"] if g["group"]==1)
    c.stop(victim,kill=True)
    owner=min(c.nodes)
    end=time.monotonic()+30
    while time.monotonic()<end:
        status=c.status(owner)
        if status and all(g["leader"] in c.nodes for g in status["groups"]):
            break
        time.sleep(.2)
    else:
        raise AssertionError("leaders did not recover")
    live=c.connect(owner)
    assert live.sql(insert,"first")["lsn"]==first["lsn"]
    assert live.last_receipt==first_id
    assert live.sql("SELECT v FROM t WHERE k=1")["rows"]==[[7]]
    c.start(victim)
    c.wait()
    with contextlib.closing(c.connect(victim)) as follower:
        assert follower.sql(insert,"first")["lsn"]==first["lsn"]
        for key,lsn in cases.items():
            follower.receipt(key,lsn)
        follower.sql("DROP TABLE t")
        assert live.sql("SELECT * FROM t WHERE k=11",as_of_lsn=first["lsn"])["rows"]==[[11,2]]
        assert int(live.sql("SELECT SUM(v) FROM t",as_of_lsn=first["lsn"])["rows"][0][0])==6
    live.close()
    # The first SQL request can race post-crash revocation of the previous
    # readers. Submit this DDL once and require visibility on every entrance.
    nodes = list(c.nodes)
    for node in nodes:
        c.stop(node, kill=True)
    for node in nodes:
        c.start(node)
    c.wait()
    with contextlib.closing(c.connect(1)) as first_client:
        first_client.sql("CREATE TABLE reopened (k INT PRIMARY KEY)")
        first_client.sql("INSERT INTO reopened VALUES(3)")
    for node in nodes:
        with contextlib.closing(c.connect(node)) as client:
            assert client.sql("SELECT k FROM reopened")["rows"] == [[3]]
    # Keep the catalog leader alive, but interrupt one participant just before
    # the first DDL. Never retry the SQL or count an unknown outcome as success.
    leaders={g["group"]:g["leader"] for g in c.status(1)["groups"]}
    meta=leaders[1]
    victim=next((n for n in leaders.values() if n and n!=meta),None)
    if victim is None:
        print("DDL election not exercised: all groups share the catalog leader",flush=True)
    else:
        with contextlib.closing(c.connect(meta)) as client:
            c.stop(victim,kill=True)
            result=client.sql("CREATE TABLE during_election (k INT PRIMARY KEY)")
            receipt=client.last_receipt
            client.receipt(receipt,result["lsn"])
        c.start(victim)
        c.wait()
        for node in nodes:
            with contextlib.closing(c.connect(node)) as follower:
                follower.receipt(receipt,result["lsn"])
                assert follower.sql("SELECT * FROM during_election")["rows"]==[]
        print("DDL acknowledged across data leader election",flush=True)
    print("native SQL generation, DDL, transactions, historical reads and lookup passed",flush=True)


def smoke_auth(exe):
    with tempfile.NamedTemporaryFile(mode="w") as cfg:
        secret = os.urandom(32).hex()
        json.dump({"auth_enabled":True, "admin_token":secret},cfg)
        cfg.flush()
        with Cluster(exe, auth=cfg.name, mode=os.environ.get("SIMPLEDB_TEST_MODE", "balanced")) as c:
            a,b=c.connect(1),c.connect(2)
            admin={"Authorization":"Bearer "+secret}
            created=a.call("/v1/admin/tenants",{"slug":"isolated"},admin,201)
            headers={"Authorization":"Bearer "+created["initial_api_key"], "X-DB-Tenant":"isolated"}
            key=created["tenant"]["api_keys"][0]["key_id"]
            b.call("/v1/query",{"sql":"CREATE TABLE r(k INT PRIMARY KEY)"},headers)
            a.call("/v1/query",{"sql":"INSERT INTO r VALUES(1)"},headers)
            assert b.call("/v1/query",{"sql":"SELECT * FROM r"},headers)["rows"]==[[1]]
            for auth,expected in [({},401),(headers,409)]:
                raw=http.client.HTTPConnection("127.0.0.1",c.port(2),timeout=10)
                raw.request("POST","/v1/query",b"{",auth)
                r=raw.getresponse()
                assert r.status==expected,(r.status,expected)
                r.read()
                raw.close()
            a.request("DELETE",f"/v1/admin/tenants/isolated/keys/{key}",headers=admin)
            r=a.getresponse()
            assert r.status==200,r.read()
            r.read()
            b.call("/v1/query",{"sql":"SELECT * FROM r"},headers,401)
            a.close()
            b.close()
            print("native SQL authentication and cross-node key revocation passed",flush=True)


if __name__=="__main__":
    import argparse
    args=argparse.ArgumentParser()
    args.add_argument("exe")
    args.add_argument("--sf1",type=Path)
    args.add_argument("--work",type=Path)
    args.add_argument("--loaded",action="store_true")
    args.add_argument("--load-only",action="store_true", help="prepare and validate a reusable SF1 volume")
    args.add_argument("--nodes",type=int,default=3)
    args.add_argument("--groups",type=int,default=3)
    args.add_argument("--partitions",type=int)
    args.add_argument("--repeats",type=int,default=3)
    args.add_argument("--chunk",type=int,default=500)
    args.add_argument("--workers",type=int,default=4)
    args.add_argument("--audit",action="store_true")
    ns=args.parse_args()
    if ns.load_only and (not ns.work or not ns.sf1 or ns.loaded):
        args.error("--load-only requires --work and --sf1 on a fresh volume")
    if ns.loaded and (not ns.sf1 or not ns.work or not (ns.work/"cluster.json").exists()):
        args.error("--loaded requires --sf1 and an existing --work")
    with Cluster(ns.exe,work=ns.work,mode=os.environ.get("SIMPLEDB_TEST_MODE","balanced"),
                 n=ns.nodes,groups=ns.groups) as cluster:
        if ns.sf1:
            bench=NativeTpch(cluster.port(1),ns.sf1,cluster.identity,
                             streams=cluster.cfg["streams"], partitions=ns.partitions,
                             workers=ns.workers,chunk=ns.chunk)
            if not bench.db.exists():
                bench.reference()
            if not ns.loaded:
                bench.load()
            if ns.audit:
                bench.audit("before")
            if ns.load_only:
                from native_bench import drain
                print("archive drained", drain(cluster, ns.sf1, "loaded", timeout=600), flush=True)
                if not bench.verify("loaded"):
                    raise RuntimeError("input verification failed")
            else:
                bench.run(repeats=ns.repeats)
                if ns.audit:
                    bench.audit("after")
        else:
            smoke(cluster)
    if not ns.sf1:
        smoke_auth(ns.exe)
