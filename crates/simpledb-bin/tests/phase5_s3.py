"""Run one test against a local, private MinIO. Never bind to public interfaces.

Use P5_S3_DIR to reopen a previous test volume (only while stopped).
The child gets temporary credentials, a new test prefix, and the PID of the
disposable instance. The log and objects survive for offline verification.
"""

import os
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import ProxyHandler, build_opener


def main():
    if not sys.argv[1:]:
        raise SystemExit("usage: MINIO=/path/to/minio python3 phase5_s3.py COMMAND [ARG...]")
    root = Path(os.getenv("P5_S3_DIR") or tempfile.mkdtemp(prefix="phase5-s3-")).resolve()
    # Do not initialize a bucket or change credentials in arbitrary storage.
    if root.exists() and any(root.iterdir()) and not (root / ".phase5-test").is_file():
        raise SystemExit(f"expected an empty test directory or a prior phase5_s3 volume: {root}")
    root.mkdir(exist_ok=True, parents=True, mode=0o700)
    (root / ".phase5-test").touch(mode=0o600)
    import fcntl

    with (root / ".phase5-test").open("r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return run(root)


def run(root):
    (root / "db" / "simpledb").mkdir(exist_ok=True, parents=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = "127.0.0.1:" + str(sock.getsockname()[1])
    endpoint = "http://" + address
    secret = secrets.token_hex(24)
    env = os.environ.copy()
    for name in ("AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_ENDPOINT_URL_S3"):
        env.pop(name, None)
    env.update(
        MINIO_ROOT_USER="simpledb-local",
        MINIO_ROOT_PASSWORD=secret,
        MINIO_BROWSER="off",
        MINIO_UPDATE="off",
        AWS_EC2_METADATA_DISABLED="true",
        AWS_ACCESS_KEY_ID="simpledb-local",
        AWS_SECRET_ACCESS_KEY=secret,
        AWS_ENDPOINT_URL=endpoint,
        AWS_REGION="us-east-1",
        SIMPLEDB_TEST_S3="s3://simpledb/" + secrets.token_hex(10),
    )
    ready = build_opener(ProxyHandler({}))
    with (root / "minio.log").open("ab") as log:
        proc = subprocess.Popen(
            [env.get("MINIO", "minio"), "server", "--address", address, root / "db"],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            for _ in range(140):
                if proc.poll() is not None:
                    raise SystemExit(f"MinIO startup failed, see {root}/minio.log")
                try:
                    with ready.open(endpoint + "/minio/health/ready", timeout=0.2) as response:
                        if response.status == 200:
                            break
                except (URLError, OSError):
                    pass
                time.sleep(0.1)
            else:
                raise SystemExit(f"MinIO not ready, see {root}/minio.log")
            env["SIMPLEDB_DISPOSABLE_MINIO_PID"] = env["P5_MINIO_PID"] = str(proc.pid)
            print("private S3", root, address, flush=True)
            return subprocess.call(sys.argv[1:], env=env)
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGCONT)
                proc.terminate()
                try:
                    proc.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


if __name__ == "__main__":
    raise SystemExit(main())
