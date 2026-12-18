#!/usr/bin/env python3
"""One deployment per namespace. Kubernetes stores orchestration progress.
Meta-Raft is the only authority for group placement and maintenance.
"""
import argparse
import hashlib
import itertools
import json
from pathlib import Path
import re
import ssl
import subprocess
import sys
import uuid

from kube import AFFINITY, FORMAT, PLAN, STS, TAG, Kube, fields, name, ready, require, terms, uid


class Controller:
    def __init__(self, args):
        self.k = Kube(args)
        self.args = args
        self.inventory = json.loads(args.inventory.read_text()) if args.inventory else {}
        self.cm = self.k.get("configmap", PLAN)
        self.state = json.loads(self.cm["data"]["state.json"]) if self.cm else {}
        self.op = self.state.get("pending")
        self.pause = args.pause_after

    def check_image(self, image):
        require(re.fullmatch(r"[^\s@]+@sha256:[0-9a-f]{64}", image)
                or (self.args.context.startswith("kind-") and image.startswith("local/")
                    and re.fullmatch(r"local/[a-z0-9./_-]+:[a-zA-Z0-9_.-]+", image)
                    and not image.endswith(":latest")), "expected an immutable image digest")

    def hosts(self, names):
        nodes = {n["metadata"]["name"]: n for n in self.k.obj("get", "nodes")["items"]}
        seen = set()
        for key in names:
            require(key in nodes and key in self.inventory, f"no trusted inventory for {key}")
            m = nodes[key]["metadata"]
            expected = self.inventory[key]
            host = expected["host"]
            require(m["uid"] == expected["uid"]
                    and m["labels"].get("topology.kubernetes.io/zone") == expected["zone"]
                    and re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", host)
                    and re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", expected["zone"])
                    and host.lower() not in seen, f"wrong Node UID, AZ or duplicate host for {key}")
            seen.add(host.lower())

    def member(self, i, node_id, host):
        certs = self.k.get("configmap", "simpledb-leaves")["data"]
        der = ssl.PEM_cert_to_DER_cert(certs[f"{name(i)}.crt"])
        address = f"https://{name(i)}.simpledb-internal.{self.k.ns}.svc.cluster.local"
        return dict(id=node_id, store_id=uid(), host=self.inventory[host]["host"],
                    zone=self.inventory[host]["zone"], sql=address+":8080", internal=address+":9300",
                    peer_cert_sha256=list(hashlib.sha256(der).digest()))

    def save(self):
        s = self.state
        data = {"state.json": json.dumps(s, separators=(",", ":")),
                "peer.json": json.dumps(dict(cert_path="/run/peer.crt", key_path="/run/peer.key",
                                             client_ca_path="/run/db/ca.crt")),
                "sql.json": json.dumps(dict(cert_path="/run/db/sql.crt", key_path="/run/db/sql.key"))}
        if "cluster" in s:
            data["cluster.json"] = json.dumps(s["cluster"])
            data["contacts.json"] = json.dumps([b["member"] for b in s["bindings"]])
            for i, b in enumerate(s["bindings"]):
                data[f"{name(i)}.ticket"] = "{} {} {} {} {}\n".format(
                    b["member"]["id"], b["host"], b["pod"], b["pvc"], b["action"])
        meta = {"name": PLAN, "annotations": {TAG: s["bootstrap"]}}
        if self.cm:
            meta["resourceVersion"] = self.cm["metadata"]["resourceVersion"]
            meta["uid"] = self.cm["metadata"]["uid"]
        self.cm = self.k.obj("replace" if self.cm else "create", "-f", "-",
                             data=dict(apiVersion="v1", kind="ConfigMap", metadata=meta, data=data))

    def checkpoint(self, stage):
        self.op["stage"] = stage
        self.save()
        print(self.op["id"], stage, flush=True)
        if self.pause == stage:
            raise SystemExit(0)

    def owned(self, obj):
        require(obj and obj["metadata"].get("annotations", {}).get(TAG) == self.state["bootstrap"],
                "missing or foreign resource, refusing adoption")
        return obj

    def create(self, doc):
        m = doc["metadata"]
        m.setdefault("annotations", {})[TAG] = self.state["bootstrap"]
        return self.owned(self.k.get(doc["kind"], m["name"]) or
                          self.k.obj("create", "-f", "-", data=doc))

    def sts(self):
        obj = self.owned(self.k.get("statefulset", STS))
        s = obj["spec"]
        require(obj["metadata"]["uid"] == self.state["sts"]
                and s["updateStrategy"]["type"] == "OnDelete"
                and s.get("ordinals", {}).get("start", 0) == 0
                and s["podManagementPolicy"] == "Parallel"
                and all(s.get("persistentVolumeClaimRetentionPolicy", {}).get(k, "Retain") == "Retain"
                        for k in ("whenDeleted", "whenScaled"))
                and s["template"]["spec"]["containers"][0]["name"] == "simpledb",
                "StatefulSet identity, policy or ordinal drift")
        return obj

    def patch(self, sts, *changes):
        tests = [{"op": "test", "path": "/metadata/"+key, "value": sts["metadata"][key]}
                 for key in ("uid", "resourceVersion")]
        tests.append({"op": "test", "path": "/spec/replicas", "value": sts["spec"]["replicas"]})
        patches = [{"op": "replace", "path": path, "value": value} for path, value in changes]
        return self.k.obj("patch", "statefulset", STS, "--type=json", "-p", json.dumps(tests+patches))

    def pod(self, i):
        p = self.k.get("pod", name(i))
        if not p or not p["spec"].get("nodeName"):
            return None
        require(any(o.get("controller") and o["uid"] == self.state["sts"]
                    for o in p["metadata"]["ownerReferences"]), "Pod belongs to a different controller")
        claim = f"journal-{name(i)}"
        require(any(v["name"] == "journal" and v.get("persistentVolumeClaim", {}).get("claimName") == claim
                    for v in p["spec"]["volumes"]), "unexpected volume mapping")
        pvc = self.k.get("pvc", claim)
        if not pvc or pvc.get("status", {}).get("phase") != "Bound":
            return None
        require(not pvc["metadata"].get("deletionTimestamp"), "claim is being removed")
        host = p["spec"]["nodeName"]
        return p, dict(host=host, pod=p["metadata"]["uid"], pvc=pvc["metadata"]["uid"])

    def live(self, i):
        p, actual = self.pod(i) or (None, None)
        b = self.state["bindings"][i]
        require(p and actual["host"] == b["host"] and actual["pvc"] == b["pvc"]
                and (not self.inventory or self.inventory[b["host"]] == b["physical"]), f"unexpected host or claim on {name(i)}")
        return p

    def bootstrap(self):
        s, op = self.state, self.op
        self.hosts(op["hosts"])
        if "sts" not in s:
            for doc in self.k.templates("services.yaml"):
                self.create(doc)
            doc = next(self.k.templates("statefulset.yaml"))
            doc["spec"]["replicas"] = len(op["hosts"])
            fields(doc)[:] = terms(op["hosts"])
            doc["spec"]["template"]["spec"]["containers"][0]["image"] = op["image"]
            claim = doc["spec"]["volumeClaimTemplates"][0]["spec"]
            claim["resources"]["requests"]["storage"] = op["size"]
            if op["storage_class"]:
                claim["storageClassName"] = op["storage_class"]
            s["sts"] = self.create(doc)["metadata"]["uid"]
            self.checkpoint("scheduled")
        if "cluster" not in s:
            bindings = []
            for i in range(len(op["hosts"])):
                _, b = self.k.wait(name(i), lambda: self.pod(i))
                host = b["host"]
                require(host in op["hosts"], "unexpected boot host")
                b.update(physical=self.inventory[host], member=self.member(i, i+1, host), action="bootstrap")
                bindings.append(b)
            self.hosts([b["host"] for b in bindings])
            members = [b["member"] for b in bindings]
            pins = {bytes(n["peer_cert_sha256"]) for n in members}
            require(len(pins) == len(members), "peer certificates must be unique")
            triples = list(itertools.combinations(members, 3))
            # Prefer distinct zones, then fill the least used hosts.
            max_zones = max(len({n["zone"] for n in group}) for group in triples)
            require(max_zones == 3 or op["placement"] == "prefer_zone", "need three zones")
            choices = [g for g in triples if len({n["zone"] for n in g}) == max_zones]
            counts = {n["id"]: 0 for n in members}
            def pick():
                group = min(choices, key=lambda g: sum(counts[n["id"]] for n in g))
                for n in group:
                    counts[n["id"]] += 1
                return [n["id"] for n in group]
            s["cluster"] = dict(identity={"cluster_uuid": uid(), "generation": 1},
                                bootstrap_id=s["bootstrap"], nodes=members, placement=op["placement"],
                                meta=pick(), streams={f"ls-{j}": pick() for j in range(op["groups"])},
                                dr=dict(root=op["root"], mode=op["mode"]), default_cell="ls-0")
            s.update(bindings=bindings, next_id=len(bindings)+1)
            self.checkpoint("bootstrapping")
            self.refresh(range(len(bindings)))
        self.wait_ready()
        for b in s["bindings"]:
            b["action"] = "open"

    def refresh(self, ordinals):
        for i in ordinals:
            self.k.run("annotate", "pod", name(i), "simpledb.io/config-version="+self.cm["metadata"]["resourceVersion"],
                       "--overwrite")

    def cli(self, i, command, *args, data=None):
        b = self.state["bindings"][i]
        raw = self.k.run("exec", *(["-i"] if data is not None else []), name(i), "-c", "simpledb",
                         "--", "env", "RUST_LOG=error", "simpledb", "cluster", command,
                         "--node-id", b["member"]["id"], "--file", "/plan/cluster.json",
                         "--peer-tls", "/plan/peer.json", "--peer-key", "/run/db/peer.key",
                         "--contacts", "/plan/contacts.json", *args, data=data)
        return json.loads(raw)

    def info(self, i, p):
        b = self.state["bindings"][i]
        info = self.cli(i, "native-status")
        require(info["identity"] == self.state["cluster"]["identity"]
                and info["node"] == b["member"]["id"] and info["store_id"] == b["member"]["store_id"]
                and info["pod"] == {"uid": p["metadata"]["uid"], "pvc": b["pvc"]}
                and info["native_format"] == FORMAT, "live process does not match Pod, PVC, cluster or format")
        return info

    def wait_ready(self):
        sts = self.sts()
        bindings = self.state["bindings"]
        require(sts["spec"]["replicas"] == len(bindings), "unexpected replica count")
        self.hosts([b["host"] for b in bindings])
        for i in range(len(bindings)):
            self.k.wait(name(i)+" HTTP readiness", lambda: self.pod(i) and ready(self.live(i)))
            self.k.wait(name(i)+" process binding", lambda: self.info(i, self.live(i))["sql_ready"])

    def manage(self, *args, data=None, skip=None):
        for i, b in enumerate(self.state["bindings"]):
            if i != skip and ready(self.k.get("pod", name(i)) or {"metadata": {}}):
                self.live(i)
                result = self.cli(i, "membership", *args, data=data)
                require(result["directory"]["identity"] == self.state["cluster"]["identity"],
                        "wrong generation in membership response")
                return result
        raise RuntimeError("no Ready sponsor for management")

    def job(self, job, skip=None):
        r = self.manage("status", "--job-id", job, skip=skip)
        if r["job"]:
            require(r["job"]["request"]["job"] == job, "mismatched job")
        return r

    def wait_job(self, job, goal="Completed", skip=None):
        last = None
        def poll():
            nonlocal last
            try:
                r = self.job(job, skip)
            except RuntimeError as err:
                last = str(err)
                return None
            j = r["job"]
            require(j, "no such M job")
            status = j["phase"]
            if status == goal:
                return r
            require(not j["finished"], f"job ended in {status}, inspect before proceeding")
            note = (status, len(j["completed"]), r["blocked"])
            if last != note:
                print(job, *note, flush=True)
                last = note
            return None
        return self.k.wait(f"M job {job} {goal}", poll)

    def acquire(self, job, action, *flags, data=None, skip=None):
        r = self.job(job, skip)
        if r["job"]:
            return r
        fleet = r["directory"]["fleet"]
        require(not fleet["current"], "M placement lock already held")
        return self.manage(action, "--job-id", job, "--revision", fleet["revision"],
                           *flags, data=data, skip=skip)

    def begin_operation(self, op):
        b = self.state["bindings"]
        a = self.args
        if a.command == "expand":
            self.hosts([x["host"] for x in b] + [a.host])
            i = len(b)
            require(not self.k.get("pvc", "journal-"+name(i)),
                    "retained PVC present, archive and detach it before reusing this ordinal")
            member = self.member(i, self.state["next_id"], a.host)
            require(all(x["member"]["peer_cert_sha256"] != member["peer_cert_sha256"]
                        for x in b + self.state["retired"]), "issue a fresh peer certificate first")
            op.update(i=i, host=a.host, physical=self.inventory[a.host], member=member)
        elif a.command == "shrink":
            i = len(b)-1
            require(i >= 3 and a.node_id == b[i]["member"]["id"],
                    "target must be the highest ordinal and leave at least three hosts")
            p = self.live(i)
            info = self.info(i, p)
            op.update(i=i, node_id=a.node_id, instance=info["instance"], pod=info["pod"])
        elif a.command == "rollout":
            self.check_image(a.image)
            op.update(image=a.image, remaining=list(reversed(range(len(b)))), verified=[])

    def expand(self):
        op, b = self.op, self.state["bindings"]
        i, job = op["i"], op["id"]
        host = op["host"]
        require(self.inventory[host] == op["physical"], "new host changed")
        allowed = [x["host"] for x in b[:i]]
        self.hosts(allowed+[host])
        if op["stage"] == "registered":
            require(not self.k.get("pvc", "journal-"+name(i)), "volume already exists")
            r = self.acquire(job, "join", "--member", "/dev/stdin", data=op["member"])
            require(r["job"]["request"]["intent"]["Join"]["store_id"] == op["member"]["store_id"],
                    "conflicting registration")
            self.checkpoint("admitted")
        if len(b) == i:
            sts = self.sts()
            if sts["spec"]["replicas"] == i:
                require(sorted(fields(sts), key=str) == sorted(terms(allowed), key=str), "unexpected host list")
                require(not self.k.get("pvc", "journal-"+name(i)), "volume created out of band")
                self.patch(sts, (AFFINITY, terms(allowed+[host])), ("/spec/replicas", i+1))
            else:
                require(sts["spec"]["replicas"] == i+1 and fields(sts) == terms(allowed+[host]),
                        "unexpected scale event")
            _, actual = self.k.wait(name(i), lambda: self.pod(i))
            require(actual["host"] == host, "wrong placement for admitted join")
            b.append(dict(**actual, member=op["member"], physical=op["physical"], action="join"))
            self.state["next_id"] += 1
            self.checkpoint("joined")
            self.refresh(range(i+1))
        r = self.wait_job(job, skip=i)
        require(r["directory"]["nodes"][str(op["member"]["id"])]["store_id"] == op["member"]["store_id"],
                "registration is not active")
        self.wait_ready()
        b[i]["action"] = "open"

    def shrink(self):
        op, s = self.op, self.state
        i, job, node = op["i"], op["id"], op["node_id"]
        b = s["bindings"][i]
        require(i == len(s["bindings"])-1 and i >= 3 and node == b["member"]["id"],
                "wrong departure ordinal")
        self.hosts([x["host"] for x in s["bindings"]])
        r = self.job(job, skip=i)
        if not r["job"]:
            p = self.live(i)
            info = self.info(i, p)
            require(info["instance"] == op["instance"] and info["pod"] == op["pod"], "process changed")
            self.acquire(job, "drain", "--target", node, skip=i)
        r = self.wait_job(job, skip=i)
        cert = r["job"]["stop"]
        require(cert and cert["job"] == job and cert["node"] == node
                and cert["identity"] == s["cluster"]["identity"] and cert["instance"] == op["instance"]
                and cert["store"] == b["member"]["store_id"] and cert["peer_cert_sha256"] == b["member"]["peer_cert_sha256"]
                and str(node) not in r["directory"]["nodes"]
                and r["directory"]["fleet"]["retired"].get(str(node)) == cert,
                "wrong, missing or superseded stop certificate")
        if op["stage"] == "registered":
            op["certificate"] = cert
            b["action"] = "retired"
            self.checkpoint("drained")
        sts = self.sts()
        require(cert == op["certificate"], "stop certificate drift")
        if sts["spec"]["replicas"] == i+1:
            p = self.k.wait("withdrawn SQL endpoint", lambda: self.withdrawn(i, op["pod"]["uid"]))
            require(not p["metadata"].get("deletionTimestamp")
                    and op["pod"] == dict(uid=p["metadata"]["uid"], pvc=b["pvc"]),
                    "different Pod or claim, refusing scale down")
            self.patch(sts, (AFFINITY, terms([x["host"] for x in s["bindings"][:i]])), ("/spec/replicas", i))
        else:
            require(sts["spec"]["replicas"] == i, "unexpected replica count")
        self.k.wait("removed Pod", lambda: not self.k.get("pod", name(i)))
        pvc = self.k.get("pvc", "journal-"+name(i))
        require(pvc and pvc["metadata"]["uid"] == b["pvc"]
                and not pvc["metadata"].get("deletionTimestamp"), "claim retention failed")
        s["retired"].append(dict(**s["bindings"].pop(), stop=cert))
        self.wait_ready()

    def probe_image(self):
        op = self.op
        self.check_image(op["image"])
        pod = "simpledb-check-"+op["id"]
        secure = dict(allowPrivilegeEscalation=False, readOnlyRootFilesystem=True,
                      capabilities={"drop": ["ALL"]})
        container = dict(name="format", image=op["image"], imagePullPolicy="IfNotPresent",
                         command=["simpledb", "cluster", "native-format"], securityContext=secure)
        spec = dict(automountServiceAccountToken=False, restartPolicy="Never",
                    securityContext=dict(runAsNonRoot=True, runAsUser=10001,
                                         seccompProfile={"type": "RuntimeDefault"}),
                    containers=[container])
        p = self.create(dict(apiVersion="v1", kind="Pod", metadata={"name": pod}, spec=spec))
        def finished():
            now = self.owned(self.k.get("pod", pod))
            require(now["metadata"]["uid"] == p["metadata"]["uid"]
                    and now["spec"]["containers"][0]["image"] == op["image"]
                    and now["status"]["phase"] != "Failed", "image probe failed")
            return now if now["status"]["phase"] == "Succeeded" else None
        outcome = self.k.wait("image reader and writer contract", finished)
        fmt = json.loads(self.k.run("logs", "pod/"+pod))
        require(fmt["native_format"] == FORMAT, "incompatible Raft wire, disk or archive format")
        self.k.delete_pod(outcome)

    def withdrawn(self, i, pod_uid):
        p = self.live(i)
        require(p["metadata"]["uid"] == pod_uid and not p["metadata"].get("deletionTimestamp"),
                "target Pod changed during withdrawal")
        if ready(p):
            return None
        slices = self.k.obj("get", "endpointslices", "-l", "kubernetes.io/service-name=simpledb-sql")
        return p if slices["items"] and not any(
            e.get("targetRef", {}).get("uid") == pod_uid and e["conditions"].get("ready", True)
            for item in slices["items"] for e in item["endpoints"]) else None

    def rollout(self):
        op = self.op
        b = self.state["bindings"]
        self.hosts([x["host"] for x in b])
        if op["stage"] == "registered":
            self.probe_image()
            s = self.sts()
            if s["spec"]["template"]["spec"]["containers"][0]["image"] != op["image"]:
                self.patch(s, ("/spec/template/spec/containers/0/image", op["image"]))
            self.checkpoint("scheduled")
        while op["remaining"]:
            i = op["remaining"][0]
            require(self.sts()["spec"]["template"]["spec"]["containers"][0]["image"] == op["image"],
                    "template image changed")
            if "replacement" not in op:
                self.wait_ready()
                p = self.live(i)
                info = self.info(i, p)
                job = str(uuid.uuid5(uuid.UUID(op["id"]), name(i)+"-"+str(op.get("attempt", 0))))
                op["replacement"] = dict(job=job, pod=info["pod"], instance=info["instance"],
                                         node=info["node"], store=info["store_id"], format=FORMAT)
                self.save()
            a = op["replacement"]
            job = a["job"]
            r = self.job(job, skip=i)
            if not r["job"]:
                self.acquire(job, "maintain", "--target", a["node"], "--instance", a["instance"],
                             "--store-id", a["store"], "--format", a["format"], "--pod-uid", a["pod"]["uid"],
                             "--pvc-uid", a["pod"]["pvc"], skip=i)
                r = self.job(job, skip=i)
            if not r["job"]["finished"]:
                if op["stage"] not in ("authorized", "deleted"):
                    self.wait_job(job, "Offline", skip=i)
                    self.checkpoint("authorized")
                old = self.k.get("pod", name(i))
                if old and old["metadata"]["uid"] == a["pod"]["uid"] and not old["metadata"].get("deletionTimestamp"):
                    require(op["stage"] == "authorized", "already sent a deletion for this Pod")
                    # Record the resourceVersion before the final M check. A
                    # replacement while that RPC is in flight invalidates DELETE.
                    p = self.k.wait("EndpointSlice withdrawal", lambda: self.withdrawn(i, a["pod"]["uid"]))
                    self.hosts([x["host"] for x in b])
                    r = self.job(job, skip=i)
                    rev = r["directory"]["fleet"]["revision"]
                    permit = self.manage("permit", "--job-id", job, "--revision", rev, skip=i)
                    j = permit["job"]
                    require(j == permit["directory"]["fleet"]["current"] and j["phase"] == "Offline"
                            and j["request"]["intent"]["Maintain"] == {k: v for k,v in a.items() if k != "job"}
                            and j["window"]["before"]["pod"] == a["pod"], "unrelated maintenance permit")
                    self.k.delete_pod(p)
                    self.checkpoint("deleted")
                r = self.wait_job(job, skip=i)
            j = r["job"]
            if j["phase"] == "Inconclusive" and j["window"]["after"]:
                # A container restarted before DELETE. A new job is required
                # even if the StatefulSet ordinal and claim stayed unchanged.
                self.wait_ready()
                fresh = self.info(i, self.live(i))
                require(fresh["pod"] == j["window"]["after"]["pod"]
                        and fresh["instance"] == j["window"]["after"]["instance"],
                        "a second unverified incarnation appeared")
                op["attempt"] = op.get("attempt", 0)+1
                del op["replacement"]
                self.checkpoint("scheduled")
                continue
            require(j["phase"] == "Completed" and j["window"]["after"], "no restart proof")
            self.wait_ready()
            p = self.live(i)
            info = self.info(i, p)
            after = j["window"]["after"]
            require(info["instance"] == after["instance"] != a["instance"]
                    and info["pod"] == after["pod"] != a["pod"]
                    and p["spec"]["containers"][0]["image"] == op["image"]
                    and set(after["barriers"]) == set(r["directory"]["placements"]),
                    "wrong image, incarnation or incomplete return proof")
            b[i]["pod"] = info["pod"]["uid"]
            op["verified"].append(dict(job=job, node=info["node"], pod=info["pod"]))
            del op["replacement"]
            op["remaining"].pop(0)
            op.pop("attempt", None)
            self.checkpoint("verified")

    def start(self):
        a, s = self.args, self.state
        if a.command == "status":
            print(json.dumps({"plan": s, "membership": self.manage("status")
                              if s.get("bindings") else None}, indent=2))
            return
        require(a.job_id and a.inventory, "both --job-id and --inventory required")
        job = str(uuid.UUID(a.job_id))
        require(uuid.UUID(job).int, "invalid job ID")
        parameters = {k:v for k,v in vars(a).items() if k not in
                      {"context", "namespace", "inventory", "job_id", "timeout", "pause_after"}}
        signature = hashlib.sha256(json.dumps(parameters, sort_keys=True).encode()).hexdigest()
        if job in s.get("completed", {}):
            done = s["completed"][job]
            require(a.command == "resume" or (isinstance(done,dict) and done.get("digest") == signature),
                    "job ID reused with different arguments")
            print("already completed", job, done)
            return
        if a.command == "resume":
            require(self.op and self.op["id"] == job, "no matching operation to resume")
        else:
            require(not self.op, "another operation pending, resume it first")
            op = dict(id=job, command=a.command, digest=signature)
            if a.command == "bootstrap":
                require(not self.cm, "deployment already exists")
                require(len(a.hosts) >= 3 and a.groups >= 1, "need at least three hosts and one LS")
                require(re.fullmatch(r"s3://[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)+", a.root)
                        and not set(a.root.split("/")[2:]) & {"..", "."}, "invalid object root")
                self.hosts(a.hosts)
                self.check_image(a.image)
                for i in range(len(a.hosts)):
                    require(not self.k.get("pvc", "journal-"+name(i)), "unexpected pre-existing PVC")
                require(not self.k.get("statefulset", STS), "existing StatefulSet")
                s.update(bootstrap=uid(), completed={}, retired=[])
                op.update(hosts=a.hosts, size=a.size, storage_class=a.storage_class, image=a.image,
                          groups=a.groups, root=a.root, placement=a.placement, mode=a.mode)
            else:
                require("bindings" in s, "no bootstrapped cluster")
                self.wait_ready()
                require(not self.manage("status")["directory"]["fleet"]["current"], "M placement lock held")
                self.begin_operation(op)
            self.op = s["pending"] = op
            self.checkpoint("registered")
        op = self.op
        getattr(self, op["command"])()
        s["completed"][job] = dict(command=op["command"], digest=op["digest"])
        del s["pending"]
        self.save()
        print(job, "completed", op["command"], flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--inventory", type=Path)
    parser.add_argument("--job-id")
    parser.add_argument("--timeout", type=int, default=900)
    parser.add_argument("--pause-after", choices=["registered", "scheduled", "bootstrapping",
                        "admitted", "joined", "drained", "authorized", "deleted", "verified"])
    commands = parser.add_subparsers(dest="command", required=True)
    boot = commands.add_parser("bootstrap")
    boot.add_argument("--hosts", nargs="+", required=True)
    boot.add_argument("--image", required=True)
    boot.add_argument("--root", required=True)
    boot.add_argument("--groups", type=int, default=12)
    boot.add_argument("--mode", choices=["balanced", "strict"], default="balanced")
    boot.add_argument("--placement", choices=["prefer_zone", "require_three_zones"], default="prefer_zone")
    boot.add_argument("--size", default="16Gi")
    boot.add_argument("--storage-class")
    commands.add_parser("expand").add_argument("--host", required=True)
    commands.add_parser("shrink").add_argument("--node-id", type=int, required=True)
    commands.add_parser("rollout").add_argument("--image", required=True)
    commands.add_parser("resume")
    commands.add_parser("status")
    args = parser.parse_args()
    require(args.context and re.fullmatch(r"[a-z0-9][a-z0-9-]*", args.namespace),
            "explicit context and namespace required")
    Controller(args).start()


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, RuntimeError, TimeoutError, subprocess.TimeoutExpired) as exc:
        sys.exit(f"stopped safely: {exc}")
