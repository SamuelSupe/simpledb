"""Kubernetes API operations for the native StatefulSet."""
import json
from pathlib import Path
import subprocess
import time
import uuid

HERE = Path(__file__).resolve().parent
PLAN = "simpledb-plan"
TAG = "simpledb.io/bootstrap"
STS = "simpledb"
FORMAT = 1
AFFINITY = "/spec/template/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def uid():
    return str(uuid.uuid4())


def name(i):
    return f"{STS}-{i}"


def ready(pod):
    return not pod["metadata"].get("deletionTimestamp") and any(
        c["type"] == "Ready" and c["status"] == "True"
        for c in pod.get("status", {}).get("conditions", []))


def terms(names):
    return [{"matchFields": [{"key": "metadata.name", "operator": "In", "values": [n]}]}
            for n in names]


def fields(doc):
    cursor = doc
    for part in AFFINITY[1:].split("/"):
        cursor = cursor[int(part) if isinstance(cursor, list) else part]
    return cursor


def manifests(output):
    decoder = json.JSONDecoder()
    while output.strip():
        output = output.lstrip()
        item, end = decoder.raw_decode(output)
        yield item
        output = output[end:]


class Kube:
    def __init__(self, args):
        self.cmd = ["kubectl", "--context", args.context, "--namespace", args.namespace,
                    "--request-timeout=24s"]
        self.ns = args.namespace
        self.end = time.monotonic() + args.timeout

    def run(self, *args, data=None):
        r = subprocess.run([*self.cmd, *map(str, args)], text=True, capture_output=True,
                           input=None if data is None else json.dumps(data), timeout=32)
        if r.returncode:
            raise RuntimeError(r.stderr.strip()[-800:])
        return r.stdout

    def obj(self, *args, data=None):
        text = self.run(*args, "-o", "json", data=data)
        return json.loads(text) if text.strip() else None

    def get(self, kind, key):
        return self.obj("get", kind, key, "--ignore-not-found")

    def wait(self, what, fn):
        while time.monotonic() < self.end:
            result = fn()
            if result:
                return result
            time.sleep(.8)
        raise TimeoutError(f"waiting for {what}, resume with the same job ID")

    def delete_pod(self, pod):
        m = pod["metadata"]
        require(not m.get("deletionTimestamp"), "Pod is already terminating")
        # A normal 'kubectl delete pod NAME' can delete a namesake replacement.
        self.run("delete", "--raw", f"/api/v1/namespaces/{self.ns}/pods/{m['name']}",
                 "-f", "-", data={"kind": "DeleteOptions", "apiVersion": "v1",
                                  "preconditions": {k: m[k] for k in ("uid", "resourceVersion")}})

    def templates(self, path):
        return manifests(self.run("create", "--dry-run=client", "-f", HERE / path, "-o", "json"))
