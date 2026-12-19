"""Private, reusable three-Server etcd_pending control for the Phase 5 matrix."""

import http.client
import json
import os
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

from managed_ha_drill import ManagedCluster, eventually, port, stream, url
from managed_local_bench import sample, save
from managed_tpch import query
from native_cluster import BoundConnection, NativeTpch
from preproduction import Cluster as Services


class Unbound(http.client.HTTPConnection):
    """The managed HTTP API predates the native generation contract."""

    stale = False
    identity = None
    sql = BoundConnection.sql
    call = BoundConnection.call


class Managed(ManagedCluster):
    identity = None

    def __init__(self, exe, root, etcd, minio):
        root.mkdir(parents=True, exist_ok=True)
        if any(not p for p in [etcd, minio]):
            raise ValueError("the managed control requires private etcd and minio binaries")
        super().__init__(
            root,
            SimpleNamespace(
                bin=Path(exe).resolve(strict=True),
                wal="etcd_pending",
                topology="fused",
                local_ops="read",
                legacy_bin=None,
                logs=None,
                scenario=[],
                late_start=False,
                minio=Path(minio).resolve(strict=True),
                etcd=Path(etcd).resolve(strict=True),
            ),
        )
        self.cg = os.environ.get("SIMPLEDB_TEST_CGROUP")
        self.join = os.environ.get("SIMPLEDB_CGROUP_JOIN")
        file = root / "harness.json"
        self.s3 = port()
        while self.s3 in self.cells + self.routers + self.etcd + self.peers:
            self.s3 = port()
        fields = ("cells", "routers", "etcd", "peers", "prefix", "s3")
        if file.exists():
            stored = json.loads(file.read_text())
            for field in fields:
                setattr(self, field, stored[field])
            for i, p in enumerate(self.cells):
                self.spec["nodes"][i]["origin"] = url(p)
        else:
            if any(root.iterdir()):
                raise ValueError(("expected empty managed volume", root))
            save(file, {k: getattr(self, k) for k in fields})
        self.cfg = {"streams": [stream(i) for i in range(3)]}

    @property
    def nodes(self):
        return {i + 1: self.processes[p] for i, p in enumerate(self.cells) if p in self.processes}

    def port(self, i):
        return self.routers[i - 1]

    def connect(self, i=1):
        return Unbound("127.0.0.1", self.port(i), timeout=120)

    def member(self, i):
        # The SF1 load rewrites WAL keys. Allow etcd to reclaim obsolete
        # revisions without changing its quota, durability or election settings.
        return Services.member(
            self, i, "--auto-compaction-mode", "periodic", "--auto-compaction-retention", "1m"
        )

    def spawn(self, p, cmd):
        if p in self.cells:
            cmd = ["env", "RAYON_NUM_THREADS=4", "TOKIO_WORKER_THREADS=4", *cmd]
            if self.cg:
                group = self.cg + str(self.cells.index(p) + 1)
                cmd = (
                    [self.join, group, *cmd]
                    if self.join
                    else [
                        "sh",
                        "-c",
                        'echo $$ > "$1/cgroup.procs" || exit 1; shift; exec "$@"',
                        "launch",
                        group,
                        *cmd,
                    ]
                )
        return super().spawn(p, cmd)

    def __enter__(self):
        self.previous = dict(os.environ)
        try:
            self.start_services()
            if not (self.root / "cluster.json").exists():
                self.apply(self.spec)
            elif json.loads((self.root / "cluster.json").read_text()) != self.spec:
                raise ValueError("managed configuration changed")
            # A simultaneous cold stop suspends lease expiry too. Wait for
            # natural expiration, never delete a membership key or force a lease.
            eventually(
                lambda: all(not self.kv("range", f"_global/ha/nodes/dn-{i}").get("kvs") for i in range(3)),
                timeout=60,
            )
            self.start_all()
            eventually(self.all_routers_healthy, timeout=120)
            for i in self.nodes:
                with closing(self.connect(i)) as conn:
                    if conn.sql("SELECT 1")["rows"] != [[1]]:
                        raise AssertionError("SQL probe")
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *_):
        try:
            self.close()
        finally:
            os.environ.clear()
            os.environ.update(self.previous)


class SharedTpch(NativeTpch):
    def __init__(self, c, out, partitions, workers):
        super().__init__(
            c.port(1),
            out,
            c.identity,
            streams=c.cfg["streams"],
            partitions=partitions,
            workers=workers,
            chunk=500,
        )
        self.cluster = c

    def connect(self):
        return self.cluster.connect()

    def existing_summary(self, client, sql):
        deadline = time.monotonic() + 180
        while True:
            r = query(client, sql)
            if "error" not in r:
                return r["rows"][0]
            if (
                client.stale
                or time.monotonic() >= deadline
                or "write backpressure active" not in r["error"]
            ):
                raise RuntimeError((sql, r))
            time.sleep(2)


def managed_metrics(c, output, label):
    observed = sample(c, output / "metrics.jsonl", label)
    # CPU and memory have the same units as the native sample. Raft counters
    # do not apply, so leave the list empty, and retain the original WAL series.
    return {**observed, "nodes": []}


def managed_drain(c, output, label, timeout=120):
    start = time.monotonic()
    wanted = {
        "simpledb_wal_pending_transactions",
        "simpledb_wal_pending_bytes",
        "simpledb_wal_archive_remaining",
        "simpledb_wal_archive_inflight_bytes",
        "simpledb_wal_pending_snapshot_batches",
    }
    while time.monotonic() - start < timeout:
        wal = managed_metrics(c, output, label)["wal"]

        def idle(lines):
            values = {v.split("{")[0].split()[0]: float(v.split()[-1]) for v in lines}
            return wanted <= values.keys() and not any(values[k] for k in wanted)

        if len(wal) == len(c.cfg["streams"]) and all(idle(s) for s in wal.values()):
            return round(time.monotonic() - start, 3)
        time.sleep(0.1)
    raise TimeoutError(("managed archive backlog", label, output))
