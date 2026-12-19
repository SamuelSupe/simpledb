"""One workload generator and clock for the managed, Balanced and Strict runs.

"prepare" creates the SF1 database. "sf1" and "overlap" use it after a cold
restart. "oltp" can use a fresh volume. Never open two copies of one cluster
at once, and always point each native run at its own matching S3 store.
"""

import argparse
import hashlib
import json
import math
import os
import subprocess
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from threading import Event

from managed_local_bench import save
from managed_tpch import keys
from native_bench import drain, is_write, metrics, operation_stats, parse_profiles, reconcile, seed, window
from native_cluster import Cluster
from phase5_cluster import Managed, SharedTpch, managed_drain, managed_metrics
from phase5_profile import point_coverage
from preproduction import call

SHORT = "read:0:4,write:0:3,read:0:12,write:0:12,mixed:0:16,read:4000:8,write:600:8,mixed:1000:15"


def lines(path):
    with path.open() as f:
        for line in f:
            yield json.loads(line)


def requests(directory):
    for path in sorted(directory.glob("client-*.jsonl")):
        yield from lines(path)


def usage(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return {
        "cpu": (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK"),
        "rss": int(fields[21]) * os.sysconf("SC_PAGE_SIZE"),
    }


def device_stats(out):
    dev = out.stat().st_dev
    direct = Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}/stat")
    if direct.is_file():
        return direct
    # btrfs subvolumes use a virtual st_dev. Resolve the mount source once.
    try:
        source = (
            subprocess.check_output(["findmnt", "--target", str(out), "-n", "-o", "SOURCE"], text=True)
            .strip()
            .split("[", 1)[0]
        )
    except (OSError, subprocess.CalledProcessError):
        return direct
    return Path("/sys/class/block") / Path(source).name / "stat"


def system_usage(device):
    # VM-wide only. Include ambient I/O and CPU without recording other jobs.
    with open("/proc/stat") as stats:
        ticks = [int(t) for t in stats.readline().split()[1:9]]
    tick_hz = os.sysconf("SC_CLK_TCK")
    usage = {"busy_s": (sum(ticks) - ticks[3] - ticks[4]) / tick_hz, "iowait_s": ticks[4] / tick_hz}
    if device.is_file():
        io = list(map(int, device.read_text().split()))
        usage.update(read_bytes=io[2] * 512, write_bytes=io[6] * 512, busy_ms=io[9])
        # A shared Btrfs transaction can block fdatasync while no application
        # write is in progress. Track discard and flush time independently.
        if len(io) >= 15:
            usage.update(discard_bytes=io[13] * 512, discard_ms=io[14])
        if len(io) >= 17:
            usage.update(flushes=io[15], flush_ms=io[16])
    return usage


def budgets(pids):
    result = {}
    for name, pid in pids.items():
        path = Path(f"/proc/{pid}/cgroup").read_text().strip().removeprefix("0::")
        group = Path("/sys/fs/cgroup") / path.lstrip("/")
        if not (group / "cpu.max").is_file():
            result[name] = {"path": path, "cpu": "host", "memory": "host", "oom": 0}
            continue
        events = dict(r.split() for r in (group / "memory.events").read_text().splitlines())
        result[name] = {
            "path": path,
            "cpu": (group / "cpu.max").read_text().strip(),
            "memory": (group / "memory.max").read_text().strip(),
            "oom": int(events["oom_kill"]),
        }
    return result


@contextmanager
def resources(c, out):
    """Sample separate process budgets without calling the SQL path."""
    pids = {f"server-{i}": p.pid for i, p in c.nodes.items()}
    if isinstance(c, Managed):
        pids.update({f"etcd-{i}": c.processes[p].pid for i, p in enumerate(c.etcd)})
        pids["s3"] = c.processes[c.s3].pid
    elif pid := os.environ.get("P5_MINIO_PID"):
        pids["s3"] = int(pid)
    with Path(f"/proc/{pids['server-1']}/exe").open("rb") as exe:
        fingerprint = hashlib.file_digest(exe, "sha256").hexdigest()
    baseline = budgets(pids)
    save(out / "budget.json", {"server_sha256": fingerprint, "before": baseline})
    stop = Event()
    stats = device_stats(out)

    def loop():
        with (out / "resources.jsonl").open("a") as log:
            while True:
                data = {k: usage(v) for k, v in pids.items()}
                print(
                    json.dumps({"at": time.monotonic(), "processes": data, "system": system_usage(stats)}),
                    file=log,
                    flush=True,
                )
                if stop.wait(0.25):
                    break

    with ThreadPoolExecutor(1) as monitor:
        checked = monitor.submit(loop)
        try:
            yield
        finally:
            stop.set()
            checked.result()
        end = budgets(pids)
        save(out / "budget.json", {"server_sha256": fingerprint, "before": baseline, "after": end})
        if baseline != end:
            raise AssertionError(("resource limits changed or OOM kill", baseline, end))


def reference(c, a):
    if not a.reference:
        raise ValueError("SF1 requires --reference pointing to a DuckDB reference volume")
    for file in ["settings.json", "schema.json", "tpch.duckdb", *[f"q{i:02}.json" for i in range(1, 23)]]:
        (a.output / file).symlink_to((a.reference / file).resolve(strict=True))
    return SharedTpch(c, a.output, a.partitions, a.load_workers)


def table_info(c, a):
    def inspect(query):
        info = {}
        for table, pk in keys.items():
            indexes = query("SHOW INDEX FROM " + table)["rows"]
            primary = [r[4] for r in sorted(indexes, key=lambda r: int(r[3])) if r[2] == "PRIMARY"]
            if primary != pk.split(",") or len(indexes) != len(primary):
                raise AssertionError((table, pk, indexes))
            info[table] = {"indexes": indexes, "ddl": query("SHOW CREATE TABLE " + table)["rows"]}
        info["status"] = query("SHOW TABLE STATUS")["rows"]
        return info

    if isinstance(c, Managed):
        # The managed distributed parser does not support SHOW INDEX. Check
        # the actual primary of each data stream, including index cardinality.
        result = {}
        for port in c.cells:
            shards = call(port, "/v1/datanode/health")[0]["shards"]
            for name, state in shards.items():
                if state["role"] == "primary":
                    path = "/ls/" + name + "/v1/query"
                    result[name] = inspect(
                        lambda sql, p=port, route=path: call(p, route, {"sql": sql}, timeout=120)[0]
                    )
        if set(result) != set(c.cfg["streams"]):
            raise AssertionError("incomplete managed catalogs")
    else:
        with closing(c.connect()) as client:
            result = {"catalog": inspect(client.sql)}
    save(a.output / "metadata.json", result)


def overlap(a, report):
    # Scheduling slots in the actual busy intervals. Do not count the gaps
    # spent checking results, reading the oracle or recording query timings.
    start = report["start"]
    rate = report["rate"]
    slots = set()
    durations = {}
    for q in lines(a.output / "runs.jsonl"):
        lo, hi = max(start, q["sent"]), min(start + 30, q["finished"])
        if hi > lo:
            slots.update(range(math.ceil((lo - start) * rate), math.ceil((hi - start) * rate)))
            durations[q["n"]] = hi - lo
    slots.intersection_update(range(report["planned"]))
    if not slots:
        raise AssertionError("no analytical queries overlapped with the load")
    sent = [r for r in requests(a.output) if round((r["due"] - start) * rate) in slots]
    ok = [r for r in sent if r["state"] == "ok"]
    doc = {
        "planned": len(slots),
        "seconds": sum(durations.values()),
        "by_query": durations,
        "unsent": len(slots) - len(sent),
        "attempted": len(sent),
        "success": len(ok),
        "failed": len(sent) - len(ok),
        "unknown": sum(r["state"] == "unknown" for r in sent),
        "timely_pct": 100 * sum(r["end"] - r["due"] <= 0.1 for r in ok) / len(slots),
    }
    writes = sum(is_write(a.ordinal * 10_000_000 + slot, "mixed", a.clients) for slot in slots)
    doc.update(operation_stats(sent, writes, len(slots), doc["seconds"]))
    doc["qps"] = len(ok) / doc["seconds"]
    save(a.output / "overlap.json", doc)
    print("actual overlap", doc, flush=True)


def run(c, a):
    observed, settle = (managed_metrics, managed_drain) if isinstance(c, Managed) else (metrics, drain)
    ledger = []
    # On repeated windows use disjoint keys, and reconcile the complete
    # workload history after restart, including any earlier windows.
    history = a.volume / "workloads.json"
    previous = json.loads(history.read_text()) if history.exists() else []
    config = {"args": vars(a), "footprint": c.spec if isinstance(c, Managed) else c.cfg}
    save(a.output / "config.json", config)
    audit = a.scenario in ("prepare", "sf1", "overlap")
    writes = a.scenario in ("oltp", "overlap", "seed")
    reports = []

    def sample(label):
        return observed(c, a.output, label)

    with c, resources(c, a.output):
        init = sample("initial")
        if isinstance(c, Managed):
            save(a.output / "initial.json", c.status())
        else:
            if not all(init["nodes"]) or any(
                n["baseline"] != init["nodes"][0]["baseline"] for n in init["nodes"]
            ):
                raise AssertionError("unequal or unavailable server settings")
            save(a.output / "baseline.json", init["nodes"][0]["baseline"])
            options = [n.get("optimizations", {}) for n in init["nodes"]]
            if any(o != options[0] for o in options):
                raise AssertionError(("unequal optimization settings", options))
            enabled = sorted(name for name, active in options[0].items() if active)
            if a.verify_optimizations is not None:
                expected = sorted(filter(None, a.verify_optimizations.split(",")))
                if enabled != expected:
                    raise AssertionError(("unexpected optimization settings", expected, enabled))
                if "ready_read_overlap" in expected and any(
                    "overlap" not in g for n in init["nodes"] for g in n["groups"] if g["group"] != 1
                ):
                    raise AssertionError("missing per-replica read overlap counters")
            save(a.output / "optimizations.json", options[0])
        if audit:
            t = reference(c, a)
            if a.scenario == "prepare":
                t.load(resume=a.resume)
            t.audit("audit")
            table_info(c, a)
            if a.scenario == "prepare" and not t.verify("loaded"):
                raise AssertionError("wrong SF1 input")
        if writes or a.scenario == "verify":
            reuse = (a.volume / "seeded.json").exists() or a.scenario == "verify"
            placed = seed(c, a, reuse=reuse)
            if (a.volume / "seeded.json").exists() and placed != json.loads(
                (a.volume / "seeded.json").read_text()
            ):
                raise AssertionError("partition routing changed")
            save(a.volume / "seeded.json", placed)
        print("settled before", settle(c, a.output, "prepared", timeout=600), flush=True)
        if a.scenario in ("prepare", "seed"):
            return
        if writes:
            if a.ordinal in [row["ordinal"] for row in previous]:
                raise ValueError("allocate a distinct --ordinal for each run on this volume")
            save(history, previous + [{"ordinal": a.ordinal, "output": str(a.output.resolve())}])
        # Node logs are append-only across clone, startup and cold recovery.
        # Exclude the receipt audit, which issues one point query per write.
        trace_ranges = {}

        def record(c, output, label):
            result = observed(c, output, label)
            if a.trace and not isinstance(c, Managed):
                if label.endswith(("-before", "-after")) or label in ("q-start", "q-end"):
                    trace_ranges[label] = {p: p.stat().st_size for p in a.volume.glob("node-*.log")}
            return result

        offset = a.ordinal * 10_000_000

        def measure(profile, i, on_start=None):
            label = f"{i:02}-{profile[0]}"
            result, end = window(
                c,
                a,
                placed,
                label,
                profile,
                offset + i * 1_000_000,
                ledger,
                observe=record,
                settle=settle,
                on_start=on_start,
            )
            if end > offset + (i + 1) * 1_000_000:
                raise ValueError("short window exceeded its key range")
            reports.append(result)
            save(a.output / "summary.json", reports)
            return result

        if a.scenario == "oltp":
            profiles = list(parse_profiles(a.windows))
            if not 1 <= len(profiles) <= 10:
                raise ValueError("up to 10 short windows at once")
            for i, profile in enumerate(profiles):
                measure(profile, i)
        elif a.scenario == "sf1":
            record(c, a.output, "q-start")
            t.run(repeats=1)
            record(c, a.output, "q-end")
        elif a.scenario == "overlap":
            ready, start = Event(), Future()

            def start_queries():
                ready.set()
                time.sleep(max(0, start.result(timeout=120) + 0.7 - time.monotonic()))

            with ThreadPoolExecutor(1) as executor:
                analyst = executor.submit(t.run, repeats=1, start_queries=start_queries)
                while not ready.wait(0.2):
                    if analyst.done():
                        analyst.result()
                        raise AssertionError("SF1 exited early")
                try:
                    result = measure(("mixed", 1000, "30"), 0, start.set_result)
                finally:
                    if not start.done():
                        start.set_exception(RuntimeError("load did not start"))
                analyst.result()
            overlap(a, result)
        else:
            print("checking existing ledger")
        if audit:
            t.audit("final")
        save(a.output / "drain.json", {"seconds": settle(c, a.output, "final", timeout=300)})
    if trace_ranges:
        windows = {r["label"]: (r["label"] + "-before", r["label"] + "-after") for r in reports}
        if "q-start" in trace_ranges:
            windows["sf1"] = ("q-start", "q-end")
        save(a.output / "point_trace.json", {
            label: point_coverage(trace_ranges[start], trace_ranges[end])
            for label, (start, end) in windows.items()
        })
    if writes or a.scenario == "verify":
        for row in previous:
            ledger.extend(r for r in requests(Path(row["output"])) if r["op"] == "write")
        start_at = time.monotonic()
        with c:
            ready = time.monotonic() - start_at
            sample("cold")
            checked = reconcile(c, a, placed, ledger)
            save(
                a.output / "restart.json",
                {"ready_seconds": ready, "checked": checked, "elapsed": time.monotonic() - start_at},
            )
    if any(row["failed"] for row in reports):
        raise AssertionError("some requests failed, inspect the reconciled ledger and summary")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe")
    parser.add_argument("scenario", choices=("prepare", "sf1", "oltp", "overlap", "seed", "verify"))
    parser.add_argument("--mode", choices=("managed", "balanced", "strict"), required=True)
    parser.add_argument("--volume", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--etcd")
    parser.add_argument("--minio")
    parser.add_argument("--ordinal", type=int, default=0)
    parser.add_argument("--load-workers", type=int, default=4, help="preparation only")
    parser.add_argument("--resume", action="store_true", help="resume an interrupted idempotent SF1 load")
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--groups", type=int, default=3)
    parser.add_argument("--partitions", type=int)
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--read-clients", type=int, help="read workers for split windows (default half)")
    parser.add_argument("--read-rate", type=int, default=500, help="fixed read offer for split windows")
    parser.add_argument("--verify-optimizations", help="require these exact enabled native switches")
    parser.add_argument("--seed", type=int, default=20261218)
    parser.add_argument("--cross-every", type=int, default=0)
    parser.add_argument("--sample", type=float, default=1)
    parser.add_argument("--receipts", action="store_true")
    parser.add_argument(
        "--no-idempotency",
        action="store_true",
        help="match the original unkeyed managed_local_bench HTTP workload",
    )
    parser.add_argument(
        "--trace", action="store_true", help="send distinct W3C trace IDs for protection audits"
    )
    parser.add_argument("--windows", default=SHORT)
    a = parser.parse_args()
    if a.receipts and a.mode == "managed":
        parser.error("--receipts requires a native cluster")
    a.partitions = a.partitions or a.groups
    if (
        a.nodes < 3
        or a.groups < 1
        or a.partitions < a.groups
        or a.rows < a.partitions
        or a.clients < 1
        or a.load_workers < 1
        or a.sample <= 0
        or not 0 <= a.ordinal < 50
        or a.cross_every < 0
    ):
        parser.error("invalid resource or workload settings")
    if a.resume and a.scenario != "prepare":
        parser.error("--resume is only for preparing existing tables")
    if (a.resume or a.scenario in ("sf1", "overlap", "verify")) and not (
        a.volume / "cluster.json"
    ).is_file():
        parser.error("this scenario needs an existing volume")
    a.output.mkdir(exist_ok=False, parents=True)
    if a.mode == "managed":
        if (a.nodes, a.groups) != (3, 3):
            parser.error("the control requires N=G=3")
        c = Managed(a.exe, a.volume, a.etcd, a.minio)
    else:
        c = Cluster(a.exe, a.volume, a.mode, n=a.nodes, groups=a.groups)
        if (
            c.cfg["dr"]["mode"] != a.mode
            or len(c.cfg["streams"]) != a.groups
            or len(c.cfg["nodes"]) != a.nodes
        ):
            parser.error("requested configuration does not match the volume")
    run(c, a)


if __name__ == "__main__":
    main()
