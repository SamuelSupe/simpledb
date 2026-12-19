"""Join HTTP observations, Raft decision positions and durable S3 root proofs.

Use a single, synchronized host clock. Enable RUST_LOG=warn,simpledb::protection=debug,
simpledb::scheduling=debug and phase5_matrix.py --trace. Only closed runs with
the original node logs and a completed cold reconciliation can be certified.
"""

import argparse
import json
import re
from collections import Counter
from datetime import datetime
from pathlib import Path

from managed_local_bench import percentiles, save
from native_bench import costs, leaders
from phase5_matrix import lines, requests

ANSI = re.compile(r"\x1b\[[0-9;]*m")


def traces(volume, identity, begin, end):
    decisions, roots = {}, {}
    clocks, ticks = [], []
    for log in sorted(volume.glob("node-*.log")):
        with log.open() as handle:
            for raw in handle:
                if "native-" not in raw:
                    continue
                line = ANSI.sub("", raw).strip()
                if " native-decision " in line:
                    row = json.loads(line.split(" native-decision ", 1)[1])
                    if row[5] != identity:
                        raise AssertionError(("foreign decision", log))
                    trace = row[6]
                    if trace in decisions and decisions[trace] != row:
                        raise AssertionError(("multiple decisions", trace))
                    decisions[trace] = row
                elif " native-root " in line:
                    at, root = json.loads(line.split(" native-root ", 1)[1])
                    if root["identity"] != identity:
                        raise AssertionError(("foreign root", log))
                    seq = root["sequence"]
                    if seq in roots and roots[seq][1] != root:
                        raise AssertionError(("nonunique publication", seq))
                    roots[seq] = min(at, roots.get(seq, (at,))[0]), root
                elif " native-tso-us " in line or " native-meta-late-us " in line:
                    t = datetime.fromisoformat(line.split()[0]).timestamp() * 1e6
                    if begin <= t <= end:
                        values = ticks if " native-meta-late-us " in line else clocks
                        values.append(int(line.split()[-1]))
    return decisions, roots, clocks, ticks


def covers(root, decision):
    _, epoch, positions, _, _, identity, _ = decision
    return (
        root["identity"] == identity
        and any(root["manifest"])
        and (root["round"] >= epoch or root["strict_delta"] and root["round"] + 1 == epoch)
        and bool(positions)
        and all(p["term"] > 0 and 0 < p["index"] <= root["through"].get(p["group"], 0) for p in positions)
    )


def distribution(us):
    return dict(n=len(us), **percentiles(us), max_ms=max(us, default=0) / 1000)


def verify(out, put, get):
    cfg = json.loads((out / "config.json").read_text())
    mode = cfg["args"]["mode"]
    checked = json.loads((out / "ledger-check.json").read_text())
    restart = json.loads((out / "restart.json").read_text())
    if checked != restart["checked"] or not cfg["args"]["trace"]:
        raise AssertionError("a complete traced cold reconciliation is required")
    events = list(requests(out))
    profiles = json.loads((out / "summary.json").read_text())
    sent = Counter(r["label"] for r in events)
    successful = Counter((r["label"], r["op"]) for r in events if r["state"] == "ok")
    if len({r["id"] for r in events}) != len(events) or sent != {
        p["label"]: p["attempted"] for p in profiles
    }:
        raise AssertionError("missing or duplicate client events")
    for p in profiles:
        for op in ("read", "write"):
            if successful[p["label"], op] != p[op]["success"]:
                raise AssertionError(("incomplete success history", p["label"], op))
    # A shared volume's cold reconciliation can additionally include earlier
    # ordinals. Every success in these windows still needs exactly one proof.
    writes = [r for r in events if r["op"] == "write" and r["state"] == "ok"]
    if (
        not writes
        or len(writes) > checked["confirmed"]
        or any(checked[k] for k in ("missing", "unexpected", "partial", "rejected_but_committed"))
    ):
        raise AssertionError("no successful ledger")
    begin = min(r["ack_wall_us"] - round((r["end"] - r["sent"]) * 1e6) for r in events)
    end = max(r["ack_wall_us"] for r in events)
    identity = cfg["footprint"]["identity"]
    # A paired run can retain only the node logs and release its working images.
    volume = Path(cfg["args"]["volume"])
    decisions, roots, clocks, ticks = traces(volume if volume.exists() else out, identity, begin, end)
    protocols, publication, seen = Counter(), Counter(), set()
    unprotected, lead, join = [], [], []
    for request in writes:
        trace = request["trace"]
        d = decisions.get(trace)
        if not d or trace in seen or d[0] != request["lsn"]:
            raise AssertionError(("missing, repeated or inconsistent HTTP decision", request))
        seen.add(trace)
        protocols[d[4]] += 1
        ack = request["ack_wall_us"]
        if mode == "strict":
            proof = d[3]
            if not proof:
                raise AssertionError(("Strict without proof", trace))
            seq, digest = proof
            at, root = roots[seq]
            if digest != root["manifest"] or not covers(root, d) or at > ack or d[4] == "Async":
                raise AssertionError(("premature Strict acknowledgement", trace, d, root, at, ack))
            lead.append(ack - at)
        elif mode == "balanced":
            matches = [(n, t) for n, (t, r) in roots.items() if not r["strict_delta"] and covers(r, d)]
            if not matches:
                raise AssertionError(("unarchived after drain", trace))
            seq, at = min(matches)
        else:
            raise ValueError(mode)
        publication[seq] += 1
        unprotected.append(max(0, at - ack))
        join.append(
            {
                "trace": trace,
                "id": request["id"],
                "lsn": d[0],
                "round": d[1],
                "protocol": d[4],
                "positions": d[2],
                "sequence": seq,
                "ack_us": ack,
                "publication_us": at,
            }
        )
    samples = [s for s in lines(out / "metrics.jsonl") if s["label"] != "cold"]
    before = next(s for s in samples if s["label"].endswith("-before"))
    after = samples[-1]
    if not all(before["nodes"]) or not all(after["nodes"]):
        raise AssertionError("incomplete counters")
    cost = costs(before, after)
    ops = cost["objects"]
    puts = ops["puts"] + ops["conditional_puts"]
    gets = ops["gets"] + ops["range_gets"] + ops["version_stats"]
    debt = []
    for sample in samples:
        if sample["at"] < before["at"]:
            continue
        groups = leaders(sample)
        debt.append({})  # one entry per sampled group, no follower double count
        for g, (n, _) in groups.items():
            if g != 1:
                f = n["streams"][str(g)]
                debt[-1][g] = f["debt"] + f["prewrite_bytes"] + f["staged_ddl_bytes"]
    if len(debt[-1]) != len(cfg["footprint"]["streams"]) or sum(debt[-1].values()):
        raise AssertionError(("not drained", debt[-1]))
    doc = {
        "mode": mode,
        "confirmed": len(writes),
        "protected": len(join),
        "protocol": protocols,
        "exposure_ms": distribution(unprotected),
        "above_one_second": sum(v > 1_000_000 for v in unprotected),
        "proof_before_ack_ms": distribution(lead),
        "root_count": len(publication),
        "writes_per_root": len(writes) / len(publication),
        "largest_batch": max(publication.values()),
        "debt_bytes": [sum(d.values()) for d in debt],
        "worst_stream_bytes": max(max(d.values(), default=0) for d in debt),
        "tso_ms": distribution(clocks),
        "meta_tick_delay_ms": distribution(ticks),
        "operations": ops,
        "per_1000_acks": {
            "put": 1000 * puts / len(writes),
            "read": 1000 * gets / len(writes),
            "delete": 1000 * ops["deletes"] / len(writes),
        },
        "assumed_per_1000_ops": {"put": put, "read": get},
        "cost_per_1000_acks": (puts * put + gets * get) / len(writes),
    }
    save(out / "proof-join.json", join)
    save(out / "protection.json", doc)
    print(json.dumps(doc))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path)
    p.add_argument("--put-per-1000", type=float, default=0)
    p.add_argument("--get-per-1000", type=float, default=0)
    a = p.parse_args()
    verify(a.output, a.put_per_1000, a.get_per_1000)
