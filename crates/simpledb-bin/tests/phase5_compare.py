"""Prepare reusable cold images or run the ordered three-way Phase 5 matrix.

Use only dedicated, stopped test images on the same host. Copy the database
and its corresponding disposable S3 directory together, never a running group.
See docs/PHASE5_ACCEPTANCE.md for prerequisites and resource limits.
"""

import argparse
import fcntl
import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from managed_tpch import Tpch

HERE = Path(__file__).resolve().parent
MODES = {"A": "managed", "B": "balanced", "C": "strict"}
SCENARIOS = ("oltp", "sf1", "overlap")
ORDERS = ("ABC", "BCA", "CAB")


def clone(source, target, kind):
    for suffix in ["", "-s3"] if kind != "A" else [""]:
        src = source.with_name(source.name + suffix).resolve(strict=True)
        dst = target.with_name(target.name + suffix)
        if suffix and not (src / ".phase5-test").is_file():
            raise ValueError(("missing private S3 volume", src))
        dst.mkdir(mode=0o700)
        subprocess.run(["cp", "-a", "--reflink=auto", str(src) + "/.", dst], check=True)


def execute(a, kind, scenario, volume, output, *, binary=None, switches=None, extra=()):
    env = dict(os.environ, MINIO=str(a.minio), SIMPLEDB_NATIVE_BASELINE="2pc", RUST_LOG="warn")
    cmd = [
        sys.executable,
        HERE / "phase5_matrix.py",
        binary or (a.control if kind == "A" else a.native),
        scenario,
        "--mode",
        MODES[kind],
        "--volume",
        volume,
        "--output",
        output,
        "--reference",
        a.base / "reference",
        *extra,
    ]
    if switches is not None:
        env["SIMPLEDB_NATIVE_OPTIMIZATIONS"] = switches
        cmd.extend(["--verify-optimizations", switches])
    if "--trace" in extra:
        env["RUST_LOG"] = (
            "warn,simpledb::native_perf=debug,simpledb::protection=debug,simpledb::scheduling=debug"
        )
    if scenario in ("oltp", "overlap"):
        cmd.append("--no-idempotency")
    if kind == "A":
        cmd.extend(["--etcd", a.etcd, "--minio", a.minio])
        if scenario == "prepare":
            cmd.extend(["--load-workers", "2"])
    else:
        env["P5_S3_DIR"] = str(volume) + "-s3"
        cmd = [sys.executable, HERE / "phase5_s3.py", *cmd]
    print(datetime.now(UTC).isoformat(), "starting", output.name, flush=True)
    with output.with_suffix(".log").open("x") as log:
        subprocess.run(cmd, check=True, env=env, stdout=log, stderr=subprocess.STDOUT)
    print(datetime.now(UTC).isoformat(), "finished", output.name, flush=True)


def prepare(a):
    Tpch(0, a.base / "reference").reference()
    for kind in MODES:
        for scenario, setup in zip(SCENARIOS, ("seed", "prepare", "seed"), strict=True):
            image = a.base / f"{scenario}-{kind}"
            if scenario == "overlap":
                clone(a.base / f"sf1-{kind}", image, kind)
            execute(a, kind, setup, image, a.base / f"setup-{scenario}-{kind}")


def run(a):
    a.output.mkdir(mode=0o700)
    runs = []
    failures = []
    for scenario in SCENARIOS:
        for i in range(a.rounds):
            for kind in ORDERS[i % len(ORDERS)]:
                label = f"{scenario}-{i + 1}-{kind}"
                volume = a.output / f"volume-{label}"
                clone(a.base / f"{scenario}-{kind}", volume, kind)
                target = a.output / label
                try:
                    execute(a, kind, scenario, volume, target)
                except subprocess.CalledProcessError as exc:
                    # Never retry an uncertain request. Keep the failed attempt
                    # and continue only on a fresh, independent image.
                    failures.append(label)
                    with (a.output / "failures.tsv").open("a") as file:
                        print(label, exc.returncode, sep="\t", file=file)
                    print(datetime.now(UTC).isoformat(), "failed", label, exc.returncode, flush=True)
                    for node in range(1, 4):
                        group = Path(os.environ["SIMPLEDB_TEST_CGROUP"] + str(node))
                        if (group / "cgroup.procs").read_text().strip():
                            raise RuntimeError(("busy after failed run", group)) from exc
                runs.append(target)
    status = subprocess.call(
        [sys.executable, HERE / "phase5_summary.py", "--gate", "--out", a.output / "results.json", *runs]
    )
    return status or int(bool(failures))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("prepare", "run"))
    for name in ("control", "native", "minio", "etcd", "base"):
        p.add_argument("--" + name, required=True, type=Path)
    p.add_argument("--output", type=Path)
    p.add_argument("--rounds", type=int, default=3)
    a = p.parse_args()
    if a.rounds < 3 or (a.action == "run") != bool(a.output):
        p.error("supply --output for run only, and at least three rounds")
    for name in ("control", "native", "minio", "etcd"):
        setattr(a, name, getattr(a, name).resolve(strict=True))
    prefix = os.environ["SIMPLEDB_TEST_CGROUP"]
    if a.action == "prepare":
        a.base.mkdir(mode=0o700)
    with (a.base / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for node in range(1, 4):
            d = Path(prefix + str(node))
            if (d / "cgroup.procs").read_text().strip():
                raise RuntimeError(("busy cgroup", d))
        return prepare(a) if a.action == "prepare" else run(a)


if __name__ == "__main__":
    raise SystemExit(main())
