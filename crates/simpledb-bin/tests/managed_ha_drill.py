"""Exercise the managed CLI with three real etcd members, MinIO, three managed nodes and split or fused Routers."""
import argparse
import base64
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import http.client
import json
import math
import os
from pathlib import Path
import secrets
import signal
import subprocess
import tempfile
import time
from urllib.parse import urlsplit

from preproduction import Cluster, HttpError, call, eventually, log, port, query, url


def require(ok, detail):
    if not ok:
        raise AssertionError(detail)


def name(i):
    return f"dn-{i}"


def stream(i):
    return f"ls-{i}"


class ManagedCluster(Cluster):
    def __init__(self, root, args):
        super().__init__(root, args)
        self.fused = args.topology == "fused"
        self.paused = set()
        self.ops_file = self.root / "local-ops" if "local" in args.scenario else None
        if self.ops_file:
            self.ops_file.write_text(args.local_ops)
        if args.topology != "split2":
            extra = port()
            while extra in self.cells + self.routers + self.etcd + self.peers:
                extra = port()
            self.routers.append(extra)
        self.spec = dict(
            schema_version=1, cluster_id="drill", default_cell=stream(0),
            storage_root="s3://managed-ha/data", wal_durability={"mode": args.wal},
            nodes=[dict(id=name(i), origin=url(p), failure_domain=f"host-{i}")
                   for i, p in enumerate(self.cells)],
            streams=[dict(id=stream(i), members=[name(i), name((i + 1) % 3)],
                          preferred_primary=name(i)) for i in range(3)],
            ha=dict(lease_ttl_ms=2000, preferred_wait_ms=700),
            repair=dict(enabled=False, offline_grace_ms=1200),
            balance=dict(enabled=False, stable_ms=1800, cooldown_ms=2500))
        self.rows = []
        self.command = ["--managed-cluster", "drill"]
        if args.scenario == ["recovery"]:
            self.spec["dr"] = dict(mode="strict" if args.wal == "s3_sync" else "async",
                                   recovery_root="s3://managed-ha/dr")

    def ctl(self, *args, reject=False, **env):
        result = subprocess.run([self.args.bin, "cluster", *args], capture_output=True,
                                env={**os.environ, **env}, text=True, timeout=30)
        if reject:
            require(result.returncode != 0, f"unexpected success: {args} {result.stdout}")
            return result.stderr
        require(result.returncode == 0, f"{args} failed: {result.stderr[-1000:]}")
        # Server logs can precede the JSON on stdout.
        return json.loads(result.stdout[result.stdout.index("{"):])

    def apply(self, spec, rev=0, **opts):
        file = self.root / "cluster.json"
        file.write_text(json.dumps(spec))
        return self.ctl("apply", "--file", str(file), "--expected-revision", str(rev), **opts)

    def status(self):
        result = self.ctl("status", *self.command)
        if self.args.logs:
            (self.root / "status.json").write_text(json.dumps(result, indent=2))
        return result

    def stable_reads(self, timeout=35):
        # Exercise the public path including the TSO. Do not retry a write whose
        # acknowledgement might have been lost while its coordinator was recovering.
        since = None

        def probe():
            nonlocal since
            try:
                if self.all_routers_healthy() and self.check():
                    since = since or time.monotonic()
                    return time.monotonic() - since >= 1
            except (OSError, RuntimeError, http.client.HTTPException):
                pass
            since = None
            return False

        eventually(probe, timeout=timeout)

    def healthy(self, balanced=False):
        s = self.status()
        if s["serving"] and s["redundancy_restored"] and (not balanced or s["balanced"]):
            return s

    def all_routers_healthy(self):
        # A single registered Router can make the cluster serve during a cold start.
        status = self.healthy()
        return status and len(status["routers"]) == len(self.routers)

    def live_routers(self):
        if self.fused:
            return [p for i, p in enumerate(self.routers)
                    if self.cells[i] in self.processes and i not in self.paused]
        return [p for i, p in enumerate(self.routers) if p in self.processes and i not in self.paused]

    def node(self, i, *options):
        p = self.cells[i]
        if self.fused:
            sql = self.routers[i]
            if self.ops_file:
                options = (*options, "--local-ops-file", self.ops_file)
            return self.spawn(p, [self.args.bin, "server", *self.command, "--node-id", name(i),
                                  "--listen", f"127.0.0.1:{sql}", "--advertise-url", url(sql),
                                  "--internal-listen", f"127.0.0.1:{p}",
                                  "--local-ops", self.args.local_ops, *options])
        return self.spawn(p, [self.args.bin, "data-node", *self.command, "--node-id", name(i),
                              "--listen", f"127.0.0.1:{p}", *options])

    def router(self, i):
        p = self.routers[i]
        if self.fused:
            if self.cells[i] in self.processes:
                eventually(lambda: call(p, "/v1/health", timeout=2))
            return
        eventually(self.spawn(p, [self.args.bin, "router", *self.command, "--distributed",
                                  "--listen", f"127.0.0.1:{p}", "--advertise-url", url(p)]))

    def kv(self, action, path, **fields):
        # The prefix and all three etcd data directories belong to this invocation.
        key = base64.b64encode(f"{self.prefix}/{path}".encode()).decode()
        return call(self.etcd[0], f"/v3/kv/{action}", {"key": key, **fields})[0]

    def take_key(self, path):
        record = self.kv("range", path)["kvs"][0]
        require(int(self.kv("deleterange", path)["deleted"]) == 1, path)
        return record

    def start_all(self):
        for wait in [self.node(i) for i in range(3)]:
            eventually(wait)
        for i in range(len(self.routers)):
            self.router(i)

    def stop_all(self):
        for p in (self.cells if self.fused else self.routers + self.cells):
            self.stop(p)
        eventually(lambda: not self.kv("range", "_global/ha/nodes/dn-0").get("kvs")
                   and not self.kv("range", "_global/ha/nodes/dn-1").get("kvs")
                   and not self.kv("range", "_global/ha/nodes/dn-2").get("kvs"))

    def member(self, i):
        if self.args.scenario == ["leader_turnover"]:
            # Bound the election itself to isolate a stranded renewal from a
            # legitimate loss of quorum exceeding the 2 s LS lease budget.
            return super().member(i, "--heartbeat-interval", "50", "--election-timeout", "300")
        return super().member(i)

    def start_services(self):
        # Never inherit a live cluster endpoint or write to a caller's bucket.
        for key in list(os.environ):
            if key.startswith(("SIMPLEDB_", "AWS_")):
                del os.environ[key]
        ports = set(self.cells + self.routers + self.etcd + self.peers)
        # Managed volumes are bound to the exact object endpoint across restarts.
        extra = set()
        while len(extra) < 2:
            extra.add(port())
            extra.difference_update(ports)
        self.s3 = getattr(self, "s3", min(extra))
        console = min(extra - {self.s3})
        key = secrets.token_hex(20)
        os.environ.update(AWS_ENDPOINT_URL=url(self.s3), AWS_REGION="us-east-1",
                          AWS_ACCESS_KEY_ID="drill-user", AWS_SECRET_ACCESS_KEY=key,
                          MINIO_ROOT_USER="drill-user", MINIO_ROOT_PASSWORD=key, MINIO_BROWSER="off",
                          SIMPLEDB_COORD_BACKEND="etcd", SIMPLEDB_ETCD_MODE="full",
                          SIMPLEDB_ETCD_PREFIX=self.prefix, TOKIO_WORKER_THREADS="4",
                          SIMPLEDB_ETCD_ENDPOINTS=",".join(map(url, self.etcd)))
        ready = [self.member(i) for i in range(3)]
        ready.append(self.spawn(self.s3, [self.args.minio, "server", str(self.root / "store"),
                                         "--address", f"127.0.0.1:{self.s3}",
                                         "--console-address", f"127.0.0.1:{console}"]))
        for wait in ready:
            eventually(wait)
        eventually(self.leader)
        if (self.root / "store" / "managed-ha").is_dir():
            # Reopening a private volume must not require a second CreateBucket.
            return
        eventually(lambda: subprocess.run(
            ["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--config", "-",
             "-X", "PUT", url(self.s3) + "/managed-ha"],
            input=f'user = "drill-user:{key}"\n', text=True).returncode == 0)

    def object_request(self, method, key, file=None):
        cmd = ["curl", "-fsS", "--aws-sigv4", "aws:amz:us-east-1:s3", "--config", "-",
               "-X", method, url(self.s3) + "/managed-ha/data/" + key]
        if file:
            cmd += ["--upload-file" if method == "PUT" else "--output", str(file)]
        auth = os.environ["AWS_ACCESS_KEY_ID"] + ":" + os.environ["AWS_SECRET_ACCESS_KEY"]
        subprocess.run(cmd, input=f'user = "{auth}"\n', text=True, check=True)

    def setup(self):
        self.start_services()
        log(stage="bootstrap", nodes=self.cells, routers=self.routers, etcd=self.etcd)
        current = self.args.bin
        self.args.bin = self.args.legacy_bin or current
        revision = self.apply(self.spec)["mod_revision"]
        require(not self.apply(self.spec)["changed"], "non-idempotent apply")
        if self.args.late_start:
            # Model an interrupted first apply after writing all conditional
            # markers but before atomically committing the spec and placements.
            base = "_global/ha/"
            binding = self.take_key(base + "storage")
            self.take_key(base + "spec")
            for s in self.spec["streams"]:
                self.take_key(base + "placement/" + s["id"])
            self.kv("put", base + "bootstrap", value=binding["value"])
            # Simulate interruption of the storage CAS probe itself. A foreign
            # payload with a probe-like name must still block initialization.
            key = ".smdb_probe/cas_01HFX7G8Y1FZ8Q6QRD92YQAHF6"
            probe = self.root / "probe"
            probe.write_bytes(b"not-probe")
            self.object_request("PUT", key, probe)
            self.apply(self.spec, reject=True)
            self.object_request("DELETE", key)
            probe.write_bytes(b"cas-probe")
            self.object_request("PUT", key, probe)
            self.apply(self.spec)
            require(self.kv("range", base + "storage")["kvs"][0]["value"] == binding["value"],
                    "resumed bootstrap changed storage identity")
            for wait in [self.node(i) for i in (1, 2)]:
                eventually(wait)
            for i in range(len(self.routers)):
                self.router(i)
            eventually(lambda: self.status()["serving"])
            degraded = self.status()
            require(not degraded["redundancy_restored"] and not degraded["balanced"], degraded)
            eventually(self.node(0))
            eventually(self.healthy)
            first = next(s for s in self.status()["streams"] if s["ls_id"] == stream(0))
            require(first["leader_node_id"] == name(1), "late preferred node preempted the leader")
            self.set_scheduler(True)
            eventually(lambda: self.healthy(True))
            self.set_scheduler(False)
            log(late_start="passed", interrupted_bootstrap="passed")
        else:
            self.start_all()
            if self.args.legacy_bin:
                # The older status reports serving as soon as leaders exist.
                # Wait for its actual Router views before assigning partitions.
                def routed():
                    leaders = {s["ls_id"]: s["leader_url"] for s in self.status()["streams"]}
                    return len(leaders) == 3 and all(leaders.values()) and all(
                        {s["cell_id"]: s["primary"]["url"]
                         for s in call(p, "/v1/router/topology")[0]["cells"]
                         if s["primary"]["healthy"]} == leaders for p in self.routers)
                eventually(routed)
            else:
                eventually(lambda: len(self.status()["routers"]) == len(self.routers) and self.healthy(True))
        query(self.routers[0], "CREATE TABLE ledger (id BIGINT PRIMARY KEY, v BIGINT) "
                              "PARTITION BY HASH(id) PARTITIONS 3")
        parts = query(self.routers[0], "SHOW PARTITIONS FROM ledger")["rows"]
        require({r[2] for r in parts} == {stream(i) for i in range(3)}, parts)
        self.write()
        if self.args.legacy_bin:
            self.stop_all()
            self.args.bin = current
            self.apply(self.spec, reject=True)
            args = ["apply", "--file", str(self.root / "cluster.json"), "--adopt-existing",
                    "--expected-revision", str(revision)]
            path = "ls-0/meta/wal/head"
            head = self.take_key(path)
            self.ctl(*args, reject=True)
            require(not self.kv("range", "_global/ha/storage").get("kvs"), "bad legacy adoption")
            self.kv("put", path, value=head["value"])
            require(self.ctl(*args)["adopted"], "legacy adoption failed")
            self.start_all()
            self.stable_reads()
            self.write()
            log(legacy_adoption="passed", rows=len(self.rows))

    def read(self, p):
        return query(p, "SELECT id,v FROM ledger ORDER BY id", timeout=4)["rows"]

    def check(self):
        live = self.live_routers()
        require(live, "no running Router")
        for p in live:
            data = self.read(p)
            require(data == self.rows, f"router {p} expected {len(self.rows)} rows, got "
                                       f"{len(data)}, tail={data[-5:]}")
        return True

    def write(self, router=None, replay=False):
        start = len(self.rows) + 1
        batch = [[i, 10 * i] for i in range(start, start + 6)]
        values = ",".join(f"({k},{v})" for k, v in batch)
        sql = "INSERT INTO ledger VALUES " + values
        live = self.live_routers()
        r = (start // 6) % len(live) if router is None else router
        key = f"test-{start}" if replay else None
        query(live[r], sql, key=key)
        self.rows.extend(batch)
        eventually(self.check)
        return sql, key

    def wait_out(self, i):
        eventually(lambda: all(n["node_id"] != name(i) for n in self.status()["live_nodes"]))

    def recovery(self):
        def recover(verb, *options):
            return self.ctl("recovery", verb, "--root", self.spec["dr"]["recovery_root"], *options)

        data = ["--data-root", self.spec["storage_root"]]
        query(self.routers[0], "CREATE TABLE retired (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 3")
        query(self.routers[1], "DROP TABLE retired")

        def checkpoint(ls):
            streams = self.status()["streams"]
            boundary = {s["ls_id"]: s["wal_seq"] for s in streams}

            def archived():
                report = recover("verify", *data, "--full")
                return all(report["streams"][k]["latest_wal_seq"] >= seq for k, seq in boundary.items())

            eventually(archived)
            endpoint = urlsplit(next(s["leader_url"] for s in streams if s["ls_id"] == ls))
            call(endpoint.port, endpoint.path + "/v1/admin/compact", {})
            eventually(lambda: recover("verify", *data, "--full")["streams"][ls]["verified_sst_count"] > 0)

        # Restore WAL only, an SST with a WAL suffix, and a fully flushed stream together.
        checkpoint(stream(2))
        sql, key = self.write(replay=True)
        checkpoint(stream(1))
        self.stop_all()
        for p in self.etcd:
            self.stop(p)
        status = recover("status")
        require(status["table_count"] == 1, status)
        target = self.root / "recovery-etcd"
        target.mkdir()
        fresh = Cluster(target, self.args)
        try:
            for wait in [fresh.member(i) for i in range(3)]:
                eventually(wait)
            eventually(fresh.leader)
            endpoints = ",".join(map(url, fresh.etcd))
            options = [*data, "--target-etcd", endpoints, "--etcd-prefix", fresh.prefix]
            plan = recover("plan", *options)
            require(plan["target_etcd_empty"], plan)
            restored = recover("restore", *options, "--job", "drill", "--plan", plan["plan_digest"])
            require(restored["state"] == "ready" and restored["tables_restored"] == 1, restored)
            replayed = {k: v["wals_registered"] for k, v in restored["streams"].items()}
            require(replayed[stream(1)] == 0 and replayed[stream(2)] > 0, replayed)
            recover("activate", "--job", "drill")
            self.etcd, self.prefix = fresh.etcd, fresh.prefix
            os.environ.update(SIMPLEDB_ETCD_ENDPOINTS=endpoints, SIMPLEDB_ETCD_PREFIX=self.prefix)
            self.start_all()
            self.stable_reads()
            _, headers = call(self.routers[0], "/v1/query", {"sql": sql}, key=key)
            require(headers.get("x-idempotency-replayed") == "true", "replay lost after restore")
            self.check()
            self.write()
            log(recovery="passed", mode=self.spec["dr"]["mode"], rows=len(self.rows), replayed_wals=replayed)
        finally:
            fresh.close()

    def restart(self, i):
        self.wait_out(i)
        eventually(self.node(i))
        if self.fused:
            # Existing Routers can report healthy storage before the new
            # Router has even joined. Check both roles of the replacement.
            eventually(self.all_routers_healthy)
            eventually(lambda: call(self.routers[i], "/v1/server/ready", timeout=2))
        else:
            eventually(self.healthy)

    def set_scheduler(self, enable):
        for key in ("repair", "balance"):
            self.spec[key]["enabled"] = enable
        self.apply(self.spec, self.status()["mod_revision"])
        eventually(self.healthy)

    def handoff(self, ls, target):
        reply = self.ctl("handoff", *self.command, "--ls", ls, "--to", name(target),
                         "--max-wait-ms", "5000")
        st = self.status()
        current = next(s for s in st["streams"] if s["ls_id"] == ls)
        require(reply["handed_off_to"] == name(target) and current["leader_node_id"] == name(target)
                and current["serving"] and current["redundancy_restored"], (reply, st))
        return current

    def cycles(self):
        for n in range(self.args.rounds):
            i = n % 3
            s = next(s for s in self.status()["streams"] if s["ls_id"] == stream(i))
            if s["leader_node_id"] != name(i):
                self.handoff(stream(i), i)
            target = (i + 1) % 3
            before = self.handoff(stream(i), target)
            sql, key = self.write(0, replay=True)
            start = time.monotonic()
            self.stop(self.cells[target])
            eventually(lambda: self.status()["serving"] and self.check(), timeout=15)
            read_elapsed = time.monotonic() - start
            after = next(s for s in self.status()["streams"] if s["ls_id"] == stream(i))
            require(after["leader_node_id"] == name(i) and after["term"] > before["term"]
                    and after["writer_epoch"] > before["writer_epoch"], after)
            _, headers = call(self.live_routers()[1], "/v1/query", {"sql": sql}, key=key)
            require(headers.get("x-idempotency-replayed") == "true", "request not replayed")
            self.check()
            for r in range(len(self.live_routers())):
                self.write(r)
            elapsed = time.monotonic() - start
            self.restart(target)
            self.check()
            log(round=n + 1, ls=stream(i), failed=name(target), rows=len(self.rows),
                term=after["term"], read_seconds=round(read_elapsed, 3),
                recovered_seconds=round(elapsed, 3),
                redundancy_seconds=round(time.monotonic() - start, 3))

    def repair(self):
        self.set_scheduler(True)
        eventually(lambda: self.healthy(True))
        self.stop(self.cells[0])
        self.wait_out(0)
        eventually(self.healthy)
        for i in (1, 2):
            require(len(call(self.cells[i], "/v1/datanode/health")[0]["shards"]) == 3,
                    "temporary standby not mounted")
        self.write()
        # Let a temporary member actually own the shard. Removing it without a
        # transfer on permanent-member return would drop the only live primary.
        self.handoff(stream(0), 2)
        self.write()
        self.restart(0)
        eventually(lambda: self.healthy(True))
        self.write()
        self.stop(self.cells[0])
        eventually(lambda: self.status()["serving"] and self.check(), timeout=12)
        self.write()
        self.restart(0)
        eventually(lambda: self.healthy(True))
        self.set_scheduler(False)
        log(repair="passed", rows=len(self.rows))

    def controller(self):
        # With only one Router, a deleted controller key cannot be masked by
        # a competitor. A positive TTL on the detached lease is insufficient.
        path = "_global/ha/controller"
        if self.fused:
            self.set_scheduler(True)
            old = eventually(lambda: self.kv("range", path).get("kvs"))[0]
            leader = json.loads(base64.b64decode(old["value"]))["controller_id"]
            victim = next(i for i, p in enumerate(self.routers)
                          if call(p, "/v1/health")[0]["router_id"] == leader)
            self.stop(self.cells[victim])
            self.wait_out(victim)
            eventually(lambda: (rows := self.kv("range", path).get("kvs"))
                       and rows[0]["lease"] != old["lease"] and self.status()["serving"])
            self.write()
            self.restart(victim)
            eventually(self.all_routers_healthy)
            self.set_scheduler(False)
            log(controller_reelection="passed", rows=len(self.rows))
            return
        for p in self.routers[1:]:
            self.stop(p)
        eventually(lambda: len(self.status()["routers"]) == 1)
        self.set_scheduler(True)
        eventually(lambda: self.kv("range", path).get("kvs"))
        old = self.take_key(path)

        def replacement():
            row = self.kv("range", path).get("kvs")
            if row and row[0]["lease"] != old["lease"]:
                return row[0]

        current = eventually(replacement, timeout=8)
        self.stop(self.cells[0])
        self.wait_out(0)
        eventually(self.healthy)
        require(self.read(self.routers[0]) == self.rows, "single-Router repair lost data")
        self.restart(0)
        eventually(lambda: self.healthy(True))
        for i in range(1, len(self.routers)):
            self.router(i)
        eventually(lambda: len(self.status()["routers"]) == len(self.routers) and self.healthy())
        self.stop(self.routers[0])
        old = current
        elected = eventually(replacement, timeout=20)
        require(json.loads(base64.b64decode(elected["value"]))["controller_id"] !=
                json.loads(base64.b64decode(old["value"]))["controller_id"],
                "controller did not move to the surviving Router")
        self.router(0)
        eventually(lambda: len(self.status()["routers"]) == len(self.routers) and self.healthy())
        self.write()
        self.set_scheduler(False)
        eventually(lambda: not self.kv("range", path).get("kvs"))
        log(controller_reelection="passed", rows=len(self.rows))

    def tso_pause(self):
        def elected():
            rows = self.kv("range", "_global/tso/leader").get("kvs")
            return base64.b64decode(rows[0]["value"]).decode() if rows else None

        leader = eventually(elected)
        i = self.routers.index(urlsplit(leader).port)
        target = self.cells[i] if self.fused else self.routers[i]
        process = self.processes[target]
        self.paused.add(i)
        start = time.monotonic()
        process.send_signal(signal.SIGSTOP)
        try:
            # No client traffic should be needed to rediscover a clock whose
            # TCP connection is open but no longer delivers responses.
            new = eventually(lambda: (u := elected()) and u != leader and u, timeout=18)
            eventually(lambda: self.status()["serving"] and self.check(), timeout=15)
            self.write()
            log(tso_pause="passed", old=leader, new=new, seconds=round(time.monotonic()-start,3))
        finally:
            process.send_signal(signal.SIGCONT)
            self.paused.discard(i)
        self.stable_reads()

    def session(self):
        before = next(s for s in self.status()["streams"] if s["ls_id"] == stream(0))
        if before["leader_node_id"] != name(0):
            self.handoff(stream(0), 0)
        proc = self.processes[self.cells[0]]
        self.paused.add(0)
        proc.send_signal(signal.SIGSTOP)
        try:
            self.wait_out(0)
            eventually(lambda: self.status()["serving"] and self.check())
            self.write()
        finally:
            proc.send_signal(signal.SIGCONT)
            self.paused.discard(0)
        try:
            call(self.cells[0], "/ls/ls-0/v1/query", {"sql": "CREATE TABLE stale_writer (k BIGINT PRIMARY KEY)"})
            raise AssertionError("expired writer accepted a new write after SIGCONT")
        except HttpError as error:
            require(error.headers.get("x-simpledb-outcome") == "rejected", str(error))
        eventually(self.healthy)
        self.stop(self.cells[1])
        eventually(lambda: self.status()["serving"] and self.check())
        require(name(0) in [n["node_id"] for n in self.status()["live_nodes"]], "missing registration")
        self.write()
        self.restart(1)
        path = "_global/ha/nodes/dn-0"
        old = self.take_key(path)
        eventually(lambda: (new := self.kv("range", path).get("kvs"))
                   and new[0]["lease"] != old["lease"])
        eventually(self.healthy)
        self.write()
        log(session="passed", rows=len(self.rows))

    def binding(self):
        for key, val in (("origin", url(port())), ("failure_domain", "moved")):
            s = deepcopy(self.spec)
            s["nodes"][0][key] = val
            self.apply(s, self.status()["mod_revision"], reject=True)
        s = deepcopy(self.spec)
        s["wal_durability"]["mode"] = "s3_sync" if self.args.wal == "etcd_pending" else "etcd_pending"
        self.apply(s, self.status()["mod_revision"], reject=True)
        s = deepcopy(self.spec)
        s["streams"][0]["members"].reverse()
        self.apply(s, self.status()["mod_revision"], reject=True)
        self.apply(self.spec, reject=True, SIMPLEDB_ETCD_PREFIX=self.prefix + "-wrong")
        # A second process with the same node ID must not disturb the live boot.
        duplicate = subprocess.run([self.args.bin, "data-node", *self.command, "--node-id", name(0),
                                    "--listen", f"127.0.0.1:{port()}"], capture_output=True, timeout=12)
        require(duplicate.returncode != 0 and b"duplicate live node_id" in duplicate.stderr + duplicate.stdout,
                "duplicate live node not rejected")
        self.check()
        start = self.status()
        change = deepcopy(self.spec)
        change["streams"][0]["preferred_primary"] = name(1)
        result = self.apply(change, start["mod_revision"])
        self.apply(self.spec, start["mod_revision"], reject=True)
        eventually(lambda: self.healthy() and all(n["spec_generation"] == result["generation"]
                   for n in self.status()["live_nodes"]))
        self.apply(self.spec, result["mod_revision"])
        eventually(self.healthy)
        log(binding="passed", stale_revision_rejected=True)

    def capacity(self):
        # A 64 MiB budget leaves less than 8 MiB of block cache per potential
        # stream. The target can follow, but cannot admit a planned migration.
        ls = stream(0)
        if next(s for s in self.status()["streams"] if s["ls_id"] == ls)["leader_node_id"] != name(0):
            self.handoff(ls, 0)
        self.stop(self.cells[1])
        self.wait_out(1)
        eventually(self.node(1, "--memory-limit-bytes", str(64 << 20)))
        before = eventually(self.healthy)
        target = before["node_health"][name(1)]
        require("cache" in target["admission_blockers"], target)
        previous = next(s for s in before["streams"] if s["ls_id"] == ls)
        with ThreadPoolExecutor(max_workers=1) as worker:
            denied = worker.submit(self.ctl, "handoff", *self.command, "--ls", ls, "--to", name(1),
                                   "--max-wait-ms", "1600", reject=True)
            time.sleep(.35)
            require(not denied.done(), "migration preflight exited early")
            for _ in range(4):
                require(call(self.cells[0], "/v1/datanode/health")[0]["shards"][ls]["write_ready"],
                        "insufficient target capacity froze the primary")
                time.sleep(.05)
            self.write()
            detail = denied.result()
            require("cache" in detail, detail)
        current = next(s for s in self.status()["streams"] if s["ls_id"] == ls)
        require(current["term"] == previous["term"] and current["serving"], current)
        self.stop(self.cells[1])
        self.restart(1)
        self.write()
        log(admission="passed", rows=len(self.rows))

    def controlled(self):
        ls = stream(0)
        state = next(s for s in self.status()["streams"] if s["ls_id"] == ls)
        target = 1 if state["leader_node_id"] == name(0) else 0
        cmd = ["handoff", *self.command, "--ls", ls, "--to", name(target)]
        target_node = self.processes[self.cells[target]]
        target_node.send_signal(signal.SIGSTOP)
        try:
            detail = self.ctl(*cmd, "--max-wait-ms", "250", reject=True)
            require("handoff target unavailable" in detail, detail)
            source = self.cells[1 - target]
            require(call(source, "/v1/datanode/health")[0]["shards"][ls]["write_ready"],
                    "source remained gated after timeout")
        finally:
            target_node.send_signal(signal.SIGCONT)
        eventually(self.healthy)
        self.write()

        # Concurrent callers must not both report a successful transfer.
        def request():
            return subprocess.run([self.args.bin, "cluster", *cmd, "--max-wait-ms", "5000"],
                                  capture_output=True, text=True, timeout=40)

        with ThreadPoolExecutor(max_workers=2) as workers:
            results = [workers.submit(request) for _ in range(2)]
            replies = [r.result() for r in results]
        require(sum(r.returncode == 0 for r in replies) == 1, [r.stderr for r in replies])
        success = next(r for r in replies if r.returncode == 0)
        ack = json.loads(success.stdout[success.stdout.index("{"):])
        observed = eventually(self.healthy)
        s = next(s for s in observed["streams"] if s["ls_id"] == ls)
        require(s["leader_node_id"] == name(target) and s["term"] == ack["new_term"]
                and not observed["ops"] and not observed["handoffs"], observed)
        self.write()
        log(concurrent_handoff="passed", timeout_rollback="passed", rows=len(self.rows))

    def safety(self):
        examples = {}
        for k, val in self.rows[:6]:
            sql = f"SELECT id,v FROM ledger WHERE id={k}"
            plan = query(self.routers[0], "EXPLAIN DISTRIBUTED " + sql)["rows"]
            for ls in (stream(i) for i in range(3)):
                if f"({ls})" in str(plan):
                    examples[ls] = (sql, [[k, val]])
        require(len(examples) == 3, examples)
        marker = "ls-0/.simpledb-owner-v1"
        saved_marker = self.root / "saved-marker"
        for victim in ("manifest/head", "wal/tail", "marker"):
            self.stop_all()
            if victim == "marker":
                self.object_request("GET", marker, saved_marker)
                self.object_request("DELETE", marker)
                self.apply(self.spec, reject=True)
            elif victim == "wal/tail":
                head = self.kv("range", "ls-0/meta/wal/head")["kvs"][0]["value"]
                seq = json.loads(base64.b64decode(head))["wal_seq"]
                path = f"ls-0/meta/wal/log/{seq:020}"
            else:
                path = "ls-0/meta/manifest/head"
            if victim != "marker":
                saved = self.take_key(path)
            self.start_all()

            def other_streams_up():
                status = self.status()
                bad = next(s for s in status["streams"] if s["ls_id"] == stream(0))
                require(not bad["published_leader"] and not status["serving"],
                        f"{victim} missing, unsafe promotion: {bad}")
                return all(s["serving"] for s in status["streams"] if s["ls_id"] != stream(0))

            eventually(other_streams_up)
            for _ in range(12):
                time.sleep(.25)
                other_streams_up()
            for p in self.routers:
                for sibling in (1, 2):
                    sql, expected = examples[stream(sibling)]
                    rows = query(p, sql)["rows"]
                    require(rows == expected, rows)
                try:
                    query(p, "INSERT INTO ledger VALUES (100001,1),(100002,2),(100003,3),"
                             "(100004,4),(100005,5),(100006,6)", timeout=4)
                    raise AssertionError(f"{victim} missing but write succeeded")
                except HttpError as err:
                    require(err.headers.get("x-simpledb-outcome") == "rejected", str(err))
            if victim == "marker":
                self.object_request("PUT", marker, saved_marker)
            else:
                self.kv("put", path, value=saved["value"])
            restored = eventually(self.healthy)
            terms = {s["ls_id"]: s["term"] for s in restored["streams"]}
            self.check()
            self.write()
            self.stable_reads()
            require(terms == {s["ls_id"]: s["term"] for s in self.status()["streams"]},
                    "election churn after restoring the original index")
            if victim == "wal/tail" and self.args.wal == "etcd_pending":
                eventually(lambda: not self.kv("range", f"ls-0/replicated/pending/{seq:020}").get("kvs"))
            log(safety=victim, rows=len(self.rows))

    def direct_insert(self):
        p = self.routers[0]

        def commits():
            return sum(int(line.split()[-1]) for r in self.routers
                       for line in call(r, "/v1/metrics").splitlines()
                       if line.startswith("simpledb_dist_direct_inserts_total "))

        query(p, "CREATE TABLE one_row (id BIGINT PRIMARY KEY, v BIGINT) "
                 "PARTITION BY HASH(id) PARTITIONS 3")
        base = commits()
        out = query(p, "INSERT INTO one_row VALUES (1,10)")
        require(out["rows_affected"] == 1 and out["lsn"] > 0 and commits() == base + 1, out)

        def contend(r, concurrent=True):
            try:
                return query(r, "INSERT INTO one_row VALUES (2,20)")["rows_affected"]
            except HttpError as err:
                # SQL constraint errors use HTTP 409, independently of the
                # availability/outcome headers on 503 responses.
                codes = (1062, 1020, 1205) if concurrent else (1062,)
                require(err.status == 409 and err.error.get("code") in codes, str(err))
                return 0

        with ThreadPoolExecutor(len(self.routers)) as pool:
            require(sum(pool.map(contend, self.routers)) == 1, "concurrent key committed twice")
        require(contend(p, concurrent=False) == 0, "duplicate primary key accepted")
        require(query(p, "INSERT IGNORE INTO one_row VALUES (2,99)")["rows_affected"] == 0, "IGNORE")
        require(query(p, "INSERT INTO one_row VALUES (3,30),(4,40)")["rows_affected"] == 2, "batch")
        replay = [query(r, "INSERT INTO one_row VALUES (5,50)", key="one-row-replay") for r in self.routers]
        require(len({r["lsn"] for r in replay}) == 1, replay)
        require(commits() == base + 2, "unexpected direct insert count")
        for r in self.routers:
            rows = query(r, "SELECT id,v FROM one_row ORDER BY id")["rows"]
            require(rows == [[i, i * 10] for i in range(1, 6)], rows)
        log(direct_insert="passed", direct_commits=2, rows=len(rows))

    def leader_turnover(self):
        self.stable_reads()
        for turn in range(3):
            before = {s["ls_id"]: s["term"] for s in self.status()["streams"]}
            old = eventually(self.leader)
            started = time.monotonic()
            self.stop(old)
            new = eventually(self.leader)
            election = round((time.monotonic() - started) * 1000)
            eventually(self.member(self.etcd.index(old)))
            self.stable_reads(timeout=70)
            self.write()
            after = {s["ls_id"]: s["term"] for s in self.status()["streams"]}
            log(turn=turn, old=old, new=new, election_ms=election, before=before, after=after)
            require(election < 1000, f"election took {election} ms, short-election fixture unavailable")
            require(before == after, (turn, before, after))
            time.sleep(1)

    def member_stall(self):
        # A frozen follower leaves its TCP channels open. The other two etcd
        # members can still serve both renewal proofs for longer than an LS TTL.
        self.stable_reads()
        leader = eventually(self.leader)
        for port_id in self.etcd:
            if port_id == leader:
                continue
            before = {s["ls_id"]: s["term"] for s in self.status()["streams"]}
            proc = self.processes[port_id]
            try:
                proc.send_signal(signal.SIGSTOP)
                time.sleep(2.2)
                states = [call(p, "/v1/datanode/health")[0] for p in self.cells]
                ready = {k: v["ha_term"] for node in states for k, v in node["shards"].items()
                         if v["role"] == "primary" and v["write_ready"]}
                require(ready == before, (port_id, before, ready))
            finally:
                proc.send_signal(signal.SIGCONT)
            self.stable_reads()
            self.write()
            after = {s["ls_id"]: s["term"] for s in self.status()["streams"]}
            require(before == after, (port_id, before, after))
            log(member_stall=port_id, before=before, after=after)

    def lease_stall(self):
        # Pause only the three temporary etcd members owned by this drill. A
        # stop longer than the LS budget must fence even if node TTL remains.
        p = self.routers[0]
        query(p, "CREATE TABLE stall_test (id BIGINT PRIMARY KEY, v BIGINT) "
                 "PARTITION BY HASH(id) PARTITIONS 3")

        def terms():
            return {s["ls_id"]: s["term"] for s in self.status()["streams"]}

        def insert(i):
            try:
                result = query(self.routers[i % len(self.routers)],
                               f"INSERT INTO stall_test VALUES ({i},{i*10})", timeout=15)
                require(result["rows_affected"] == 1, result)
                return "ack"
            except HttpError as err:
                if err.commit_unknown():
                    return "unknown"
                require(err.headers.get("x-simpledb-outcome") == "rejected", str(err))
                return "rejected"
            except (OSError, http.client.HTTPException):
                return "transport"

        expected = []
        for n, delay in enumerate((0.35, 0.9, 2.4)):
            self.stable_reads()
            before = terms()
            indices = range(3*n+1, 3*n+4)
            with ThreadPoolExecutor(3) as pool:
                stopped = []
                try:
                    for port_id in self.etcd:
                        proc = self.processes[port_id]
                        proc.send_signal(signal.SIGSTOP)
                        stopped.append(proc)
                    start = time.monotonic()
                    futures = {i: pool.submit(insert, i) for i in indices}
                    time.sleep(delay)
                    require(not any(f.done() and f.result() == "ack" for f in futures.values()),
                            "acknowledged while all etcd members were stopped")
                    if delay > 2:
                        for node in self.cells:
                            shards = call(node, "/v1/datanode/health")[0]["shards"]
                            require(all(not s["write_ready"] for s in shards.values()), shards)
                finally:
                    for proc in stopped:
                        proc.send_signal(signal.SIGCONT)
                elapsed = time.monotonic() - start
                outcomes = {i: f.result() for i, f in futures.items()}
            self.stable_reads(timeout=60)
            after = terms()
            rows = query(p, "SELECT id,v FROM stall_test ORDER BY id")["rows"]
            for i, result in outcomes.items():
                present = [i, i*10] in rows
                require(result != "ack" or present, (i, result, rows))
                require(result != "rejected" or not present, (i, result, rows))
                if present:
                    expected.append([i, i*10])
            require(expected == rows, rows)
            log(etcd_pause_s=round(elapsed, 3), before=before, after=after,
                outcomes=outcomes, visible=[i for i, _ in rows])
            if delay < 1:
                require(before == after, "short etcd stall caused a new LS term")
            else:
                require(all(after[k] > t for k, t in before.items()), "expired LS term survived")
            self.write()
        self.stop_all()
        self.start_all()
        self.stable_reads(timeout=60)
        for r in self.routers:
            require(query(r, "SELECT id,v FROM stall_test ORDER BY id")["rows"] == expected, expected)
        log(lease_stall="passed", recovered=len(expected))

    def disaster(self):
        # A single etcd loss must allow progress. With no majority, stop confirming writes.
        terms = {s["ls_id"]: s["term"] for s in self.status()["streams"]}
        idx = self.etcd.index(eventually(self.leader))
        self.stop(self.etcd[idx])
        eventually(self.leader)
        self.stable_reads()
        self.write()
        surviving = sum(s["term"] == terms[s["ls_id"]] for s in self.status()["streams"])
        log(etcd="one_member_down", rows=len(self.rows), unchanged_primary_terms=surviving)
        other = (idx + 1) % 3
        self.stop(self.etcd[other])
        time.sleep(6)
        for p in self.cells:
            require(all(not sh["write_ready"] for sh in call(p, "/v1/datanode/health")[0]["shards"].values()),
                    f"still writable without quorum on {p}")
        # Also check the user-facing endpoints. The ledger comparison after
        # recovery must exclude both requests even if a response timed out.
        unavailable = []
        for i, p in enumerate(self.routers):
            try:
                call(p, "/v1/ready", timeout=2)
                raise AssertionError(f"Router {i} remained ready without a quorum")
            except HttpError as err:
                require(err.status == 503, str(err))
            try:
                query(p, f"INSERT INTO ledger VALUES ({900001+i},1)", timeout=5)
                raise AssertionError(f"Router {i} confirmed a write without a quorum")
            except HttpError as err:
                require(500 <= err.status < 600, str(err))
                unavailable.append(err.headers.get("x-simpledb-outcome", f"http_{err.status}"))
            except (OSError, http.client.HTTPException):
                unavailable.append("transport")
        log(etcd="no_quorum", router_outcomes=unavailable)
        for wait in [self.member(idx), self.member(other)]:
            eventually(wait)
        eventually(self.leader)
        self.stable_reads(timeout=60)
        for p in self.routers:
            eventually(lambda: call(p, "/v1/ready")[0]["status"] == "ok")
        self.write()
        log(etcd="quorum_restored", rows=len(self.rows))
        self.stop_all()
        self.apply(self.spec, reject=True, SIMPLEDB_ETCD_PREFIX=self.prefix + "-after-crash")
        self.start_all()
        self.stable_reads()
        log(disaster="passed", rows=len(self.rows))

    def store_pause(self):
        store = self.processes[self.s3]
        with ThreadPoolExecutor(max_workers=1) as executor:
            store.send_signal(signal.SIGSTOP)
            try:
                request = executor.submit(self.write)
                if self.args.wal == "etcd_pending":
                    # Small transactions are acknowledged by etcd. The pending
                    # payload must survive an immediate primary crash.
                    request.result(timeout=6)
                    acknowledged = True
                    before = next(s for s in self.status()["streams"] if s["ls_id"] == stream(0))
                    target = next(i for i in range(3) if name(i) == before["leader_node_id"])
                    self.stop(self.cells[target])
                else:
                    # This request requires an S3 acknowledgement and must wait.
                    time.sleep(2)
                    acknowledged = request.done() and request.exception() is None
                    require(not acknowledged, "sync S3 write acknowledged while MinIO was stopped")
            finally:
                store.send_signal(signal.SIGCONT)
            request.result(timeout=15)
        if self.args.wal == "etcd_pending":
            eventually(lambda: self.status()["serving"] and self.check())
            self.restart(target)
        self.stable_reads()
        self.write()
        log(store_pause="passed", acknowledged_while_down=acknowledged, rows=len(self.rows))

    def watches(self):
        # Remove the publication without touching its claim. The old publication
        # must not be taken as proof of a valid new term by either Router.
        ls = stream(0)
        time.sleep(.8)
        before = next(s for s in self.status()["streams"] if s["ls_id"] == ls)
        self.take_key(f"{ls}/ha/leader")

        def replaced():
            st = self.healthy()
            if not st:
                return False
            s = next(s for s in st["streams"] if s["ls_id"] == ls)
            return s if s["term"] > before["term"] else None

        after = eventually(replaced)
        self.write()
        log(leader_deletion="passed", old_term=before["term"], new_term=after["term"])

    def local(self):
        def switch(value, enabled):
            tmp = self.ops_file.with_suffix(".tmp")
            tmp.write_text(value)
            tmp.replace(self.ops_file)
            expected = 'simpledb_local_ops_enabled{op="read"} ' + str(int(enabled))
            eventually(lambda: all(expected in call(p, "/v1/metrics") for p in self.routers))

        def count(i):
            return sum(int(v.split()[-1]) for v in call(self.routers[i], "/v1/metrics").splitlines()
                       if v.startswith("simpledb_dispatch_total{") and 'path="local"' in v)

        for p in self.routers:
            eventually(lambda: call(p, "/v1/server/ready"))
        sql = "SELECT id,v FROM route_probe WHERE id=1"
        query(self.routers[0], "CREATE TABLE route_probe(id BIGINT PRIMARY KEY,v BIGINT) "
              "PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (100),"
              "PARTITION p1 VALUES LESS THAN (200), PARTITION p2 VALUES LESS THAN (300))")
        query(self.routers[0], "INSERT INTO route_probe VALUES(1,10),(101,20),(201,30)")
        switch("off", False)
        ref = query(self.routers[0], sql)
        require(ref["rows"] == [[1,10]], ref)
        def check(i, local):
            before = count(i)
            r = query(self.routers[i], sql)
            require(r["rows"] == ref["rows"] and r["columns"] == ref["columns"], r)
            require((count(i) > before) == local, (i, local, before, count(i)))
        check(0, False)
        if not self.healthy(True):
            self.set_scheduler(True)
            eventually(lambda: self.healthy(True))
            self.set_scheduler(False)
        switch("read", True)
        check(0, True)
        check(1, False)
        self.handoff(stream(0), 1)
        check(0, False)
        check(1, True)
        switch("invalid", False)
        check(1, False)
        self.handoff(stream(0), 0)
        switch("read", True)
        check(0, True)
        for p in self.routers:
            require(not any('path="local"' in line and 'op="write"' in line
                            for line in call(p, "/v1/metrics").splitlines()), "unexpected local write")
        log(local="passed", switches=4, handoffs=2)

    def traffic(self):
        expected = {k: v for k, v in self.rows}
        end = time.monotonic() + self.args.seconds

        def worker(i):
            result = []
            for slot in range(20 * self.args.seconds):
                scheduled = end - self.args.seconds + slot / 20
                now = time.monotonic()
                if now < scheduled:
                    time.sleep(scheduled - now)
                elif now >= scheduled + .05:
                    continue
                sent = time.monotonic()
                start = (i + 1) * 100_000_000 + len(result) * 6
                values = ",".join(f"({k},{10*k})" for k in range(start, start + 6))
                try:
                    query(self.routers[i % len(self.routers)], "INSERT INTO ledger VALUES " + values, timeout=6)
                    outcome = "confirmed"
                except HttpError as err:
                    outcome = err.headers.get("x-simpledb-outcome", f"http_{err.status}")
                except (OSError, http.client.HTTPException):
                    outcome = "transport"
                result.append((start, outcome, (time.monotonic() - sent) * 1000))
            return result

        with ThreadPoolExecutor(max_workers=len(self.routers)) as workers:
            runs = [workers.submit(worker, i) for i in range(len(self.routers))]
            for i in range(self.args.faults):
                time.sleep(1)
                victim = i % 3
                require(time.monotonic() < end, "increase --seconds to cover all faults")
                self.stop(self.cells[victim])
                self.restart(victim)
            results = [item for run in runs for item in run.result()]
        latencies = sorted(ms for _, x, ms in results if x == "confirmed")
        require(latencies, "no writes confirmed")
        self.stop_all()
        self.start_all()
        eventually(self.all_routers_healthy)
        reference = None
        for p in self.routers:
            actual = self.read(p)
            data = dict(actual)
            require(len(data) == len(actual), "duplicate primary key")
            if reference is not None:
                require(data == reference, "Routers disagree after cold recovery")
            reference = data
            for start, outcome, _ in results:
                batch = {k: k * 10 for k in range(start, start + 6)}
                count = len(batch.keys() & data.keys())
                require(count == 6 or (outcome != "confirmed" and count == 0),
                        f"missing or partial commit {start} {outcome} count={count}")
                require(not count or outcome != "rejected", f"rejected write is visible: {start}")
                if count:
                    expected.update(batch)
            require(data == expected, f"row mismatch on {p}")
        self.rows = sorted([k, v] for k, v in expected.items())
        self.check()
        if self.args.logs:
            records = [dict(first_id=k, outcome=outcome, elapsed_ms=round(ms, 3),
                            committed_after_restart=k in expected) for k, outcome, ms in results]
            (self.root / "requests.json").write_text(json.dumps(records))
        log(traffic=dict(Counter(outcome for _, outcome, _ in results)), rows=len(self.rows),
            committed_after_uncertain=sum(k in expected and outcome != "confirmed" for k, outcome, _ in results),
            missed_slots=len(self.routers) * 20 * self.args.seconds - len(results),
            confirmed_ms={f"p{n}": round(latencies[math.ceil(len(latencies) * n / 100) - 1], 2)
                          for n in (50, 95, 99)})


def main():
    scenarios = ["binding", "controlled", "capacity", "cycles", "repair", "controller", "session", "watches", "safety",
                 "store_pause", "disaster", "traffic"]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, required=True)
    initial = parser.add_mutually_exclusive_group()
    initial.add_argument("--legacy-bin", type=Path, help="initialize with an unbound Multi-LS binary, then adopt offline")
    initial.add_argument("--late-start", action="store_true", help="resume bootstrap and delay the preferred primary")
    parser.add_argument("--etcd", default="etcd")
    parser.add_argument("--minio", default="minio")
    parser.add_argument("--topology", choices=["split2", "split3", "fused"], default="split2")
    parser.add_argument("--local-ops", choices=["off", "read"], default="off")
    parser.add_argument("--wal", choices=["etcd_pending", "s3_sync"], default="etcd_pending")
    parser.add_argument("--scenario", nargs="+", choices=[*scenarios, "recovery", "local", "tso_pause",
                      "direct_insert", "lease_stall", "member_stall", "leader_turnover"], default=scenarios)
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--faults", type=int, default=5)
    parser.add_argument("--logs", type=Path)
    args = parser.parse_args()
    if "local" in args.scenario and (args.topology != "fused" or args.local_ops != "read"):
        parser.error("local requires --topology fused --local-ops read")
    if args.topology != "fused" and args.local_ops != "off":
        parser.error("local operations require a fused server")
    if args.topology == "fused" and args.legacy_bin:
        parser.error("use a split deployment to adopt a legacy cluster")
    if "leader_turnover" in args.scenario and len(args.scenario) != 1:
        parser.error("run leader_turnover alone with its short etcd election timeout")
    if "recovery" in args.scenario and (len(args.scenario) != 1 or args.legacy_bin or args.late_start):
        parser.error("run recovery alone on a fresh cluster")
    if args.rounds < 1 or args.seconds < 1 or args.faults < 0:
        parser.error("--rounds and --seconds must be positive, --faults must be nonnegative")
    args.bin = args.bin.resolve(strict=True)
    if args.legacy_bin:
        args.legacy_bin = args.legacy_bin.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="managed-ha-") as temp:
        root = Path(temp) if not args.logs else args.logs.resolve()
        if args.logs:
            root.mkdir(parents=True, exist_ok=False)
        cluster = ManagedCluster(root, args)
        try:
            cluster.setup()
            for scenario in args.scenario:
                log(scenario=scenario, wal=args.wal)
                getattr(cluster, scenario)()
            log(result="passed", wal=args.wal, rows=len(cluster.rows))
        finally:
            cluster.close()


if __name__ == "__main__":
    main()
