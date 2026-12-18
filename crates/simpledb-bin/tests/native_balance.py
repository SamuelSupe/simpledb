"""Real Raft groups, HTTP and private S3. Run against disposable directories only."""
import argparse
import collections
import concurrent.futures
import contextlib
import http.client
import json
import os
import signal
import threading
import time

from native_cluster import Cluster
from native_bench import boundaries, placement
from native_scale import Ledger, manage, phase, revision, status, verify
from native_repair import sql


def control(r):
    return r["directory"]["fleet"]["control"]


def view(r):
    h = r["health"]
    if h["revision"] == revision(r) and not r["job"]:
        return h.get("balance") or {}
    return {}


def change(c, action, kind):
    deadline=time.monotonic()+25
    while True:
        try:
            r=status(c)
            if (kind in control(r)["paused"]) != (action=="pause"):
                r=manage(c,action,"--kind",kind,"--revision",revision(r))
            assert (kind in control(r)["paused"]) == (action == "pause")
            return r
        except RuntimeError as e:
            if not any(msg in str(e) for msg in ("stale","busy","outcome unknown","fenced")) or time.monotonic()>=deadline:
                raise
            time.sleep(.15)


def wait(c, condition, why, timeout=200):
    until = time.monotonic() + timeout
    last = None
    r = None
    while time.monotonic() < until:
        for i,p in c.nodes.items():
            if p.poll() is not None:
                raise RuntimeError((i, c.dir))
        try:
            r = status(c)
        except RuntimeError:
            time.sleep(.2)
            continue
        b = view(r)
        op = r.get("job")
        p = (b.get("candidate") or (op and op["request"]["intent"].get("Balance")) or {})
        moves = control(r)
        now = (revision(r), phase(op) if op else None, moves["transfers"], moves["relocations"],
               b.get("replica_gap"), b.get("leader_gap"), p.get("reason"),
               p.get("group"), p.get("source"), p.get("target"), b.get("blocked") or r["blocked"])
        if now != last:
            print(why, now, flush=True)
            last = now
            with (c.dir/"samples.jsonl").open("a") as f:
                print(json.dumps(r,separators=(",",":")), file=f)
        if condition(r,b):
            return r
        time.sleep(.005 if why in ("interrupt transfer","interrupt learner") else .1)
    raise TimeoutError((why, last, r["health"] if r else None, c.dir))


def fresh(c):
    return wait(c, lambda r,b: b.get("groups"), "sample", 35)


def restart(c):
    ids=list(c.nodes)
    for i in ids:
        c.stop(i,kill=True)
    for i in ids:
        c.start(i)
    c.wait()


def steady(r,b):
    return (b.get("groups") and b["replica_gap"]<=1 and b["leader_gap"]<=1
            and not r["health"]["zone_degraded"])


def equal(c):
    paused=change(c,"pause","replica")
    change(c,"pause","leader")
    bad=manage(c,"resume","--kind","replica","--revision",revision(paused),fail=True)
    assert "stale" in bad, bad
    assert not control(fresh(c))["last_balance"]
    restart(c)
    old=fresh(c)
    assert set(control(old)["paused"])=={"replica","leader"}
    print("initial", {i:(v["replicas"],v["leaders"]) for i,v in view(old)["nodes"].items()})
    ledger=Ledger(c)
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        worker=pool.submit(ledger.write)
        try:
            time.sleep(3)
            assert revision(status(c)) == revision(old)
            change(c,"resume","leader")
            change(c,"resume","replica")
            result=wait(c,steady,"balancing")
        finally:
            ledger.quit.set()
            worker.result(timeout=80)
    verify(c,result)
    ctl=control(result)
    assert not ctl["inconclusive"],ctl
    assert ctl["transfers"] or view(old)["leader_gap"]<=1
    assert ctl["relocations"] or view(old)["replica_gap"]<=1
    assert result["directory"]["fleet"]["repairs"] == 0
    ledger.check()
    print("balanced", {i:(v["replicas"],v["leaders"]) for i,v in view(result)["nodes"].items()}, ctl)
    time.sleep(4)
    assert revision(status(c)) == revision(result)
    restart(c)
    assert control(status(c)) == ctl
    ledger.check()
    print("cold verified", len(c.nodes), len(c.cfg["streams"]),flush=True)


def store(c):
    change(c,"pause","replica")
    change(c,"pause","leader")
    fresh(c)
    pid=int(os.environ["SIMPLEDB_DISPOSABLE_MINIO_PID"])
    assert pid>1 and os.path.basename(os.readlink(f"/proc/{pid}/exe"))=="minio"
    os.kill(pid,signal.SIGSTOP)
    try:
        paused=change(c,"resume","replica")
        wait(c,lambda r,b: "object store slow" in str(b.get("blocked")), "store paused",20)
        time.sleep(4)
        r=status(c)
        assert revision(r)==revision(paused) and not r["health"]["degraded"]
    finally:
        os.kill(pid,signal.SIGCONT)
    change(c,"resume","leader")
    r=wait(c,steady,"resumed")
    assert control(r)["relocations"]
    verify(c,r)
    print("store stall recovered")


def zone(c):
    change(c,"pause","replica")
    change(c,"pause","leader")
    paused=change(c,"pause","repair")
    sql(c,1,"CREATE TABLE azlog(k INT PRIMARY KEY, v INT)")
    sql(c,1,"INSERT INTO azlog VALUES(1,1)","base")
    c.stop(5,kill=True)
    c.stop(3,kill=True)
    wait(c, lambda r,b: any(x["elapsed_ms"]>=4500 and "repair paused" in x["blocked"]
         for x in r["health"]["degraded"]), "repair paused",30)
    assert revision(status(c))==revision(paused)
    sql(c,1,"INSERT INTO azlog VALUES(2,2)","reduced")
    change(c,"resume","repair")
    expected=len(c.cfg["streams"])+1
    r=wait(c,lambda r,b: r["directory"]["fleet"]["repairs"]==expected
           and len(r["health"]["zone_degraded"])==expected and b.get("groups"),"repair in two zones")
    verify(c,r)
    assert not control(r)["relocations"]
    c.start(5)
    c.wait()
    time.sleep(4)
    assert revision(status(c))==revision(r)
    change(c,"resume","replica")
    fixed=wait(c,lambda r,b: not r["health"]["zone_degraded"] and b.get("groups"),"restore AZ")
    assert control(fixed)["relocations"]==expected
    assert all(5 in g["peers"].values() for g in fixed["directory"]["placements"].values())
    assert set(control(fixed)["paused"])=={"leader"}
    verify(c,fixed)
    assert sql(c,5,"SELECT * FROM azlog ORDER BY k")["rows"]==[[1,1],[2,2]]
    print("restored full AZ coverage",expected,"groups")


def interrupt(c):
    change(c,"pause","repair")
    change(c,"pause","leader")
    before=fresh(c)
    leader=view(before)["groups"]["1"]["node"]
    idle=next(i for i in c.nodes if i!=leader)
    # Empty one voter's leadership portfolio without removing its votes.
    # During the gap, the other two must not be nominated for a transfer.
    c.stop(idle,kill=True)
    change(c,"resume","leader")
    wait(c,lambda r,b: any(f["node"]==idle and f["elapsed_ms"]>=4500
                           for f in r["health"]["degraded"]),"no target while offline",25)
    assert control(status(c))["last_balance"] is None
    c.start(idle)
    c.wait()
    seen=wait(c,lambda r,b: r["job"] and phase(r["job"])=="Transferring","interrupt transfer",30)
    j=seen["job"]
    plan=j["request"]["intent"]["Balance"]
    assert plan["target"]==idle,plan
    c.stop(idle,kill=True)
    # Pause during an active action. It must still be resolved and audited.
    change(c,"pause","leader")
    completed=wait(c,lambda r,b: not r["job"],"checking timeout",30)
    audit=status(c,j["request"]["job"])["job"]
    assert phase(audit)=="Inconclusive",audit
    ctl=control(completed)
    assert not ctl["transfers"] and ctl["inconclusive"]==1 and not ctl["relocations"]
    assert ctl["leader_until_ms"][str(plan["group"])]>audit["election"]["checked_ms"]
    assert completed["directory"]["placements"]==before["directory"]["placements"]
    print("transfer outcome",audit["election"], "unchanged vote set")
    c.start(idle)
    c.wait()
    verify(c,completed)
    change(c,"resume","repair")
    change(c,"resume","leader")
    result=wait(c,steady,"recovered after failed transfer")
    assert control(result)["transfers"]>0
    assert result["directory"]["fleet"]["repairs"]==0
    verify(c,result)
    print("timed out request recovered without vote changes")


def preempt(c):
    change(c,"pause","leader")
    original=change(c,"pause","repair")
    r=wait(c,lambda r,b: r["job"] and phase(r["job"]) in ("Adding","Catching"),
           "interrupt learner",30)
    j=r["job"]
    m=j["changes"][0]
    plan=j["request"]["intent"]["Balance"]
    assert plan["reason"]=="ReplicaCount"
    victim=next(n for n in m["before"].values() if n!=m["source"] and n!=plan["leader"])
    c.stop(victim,kill=True)
    change(c,"pause","replica")
    stopped=wait(c,lambda r,b: r["job"] is None,"yield to lost voter",40)
    result=status(c,j["request"]["job"])["job"]
    assert phase(result)=="Cancelled" and not result["reserved"] and not result["stop"]
    assert [m["group"],m["to"]] in stopped["directory"]["fleet"]["invalid_peers"]
    assert stopped["directory"]["placements"]==original["directory"]["placements"]
    change(c,"resume","repair")
    result=wait(c,lambda r,b: r["directory"]["fleet"]["repairs"]==len(c.cfg["streams"])+1
           and b.get("groups"),"heal")
    c.start(victim)
    c.wait()
    verify(c,result)
    assert not control(result)["relocations"]
    print("planned placement cancelled and actual deficit repaired")


def active_peaks(b):
    return max(n["leader_load"]+(n["cpu_permille"] or 0)//2 for n in b["nodes"].values())


def hot(c):
    change(c,"pause","leader")
    change(c,"pause","replica")
    # With a balanced placement there is no initial count-driven move.
    # A cold restart is allowed to elect arbitrary leaders.
    change(c,"resume","leader")
    r=wait(c,lambda r,b: b.get("groups") and b["leader_gap"]<=1,"prebalance")
    change(c,"pause","leader")
    d=r["directory"]["placements"]
    b=view(r)
    source=b["groups"]["1"]["node"]
    groups=[g for g,v in b["groups"].items() if g!="1" and v["node"]==source]
    assert len(groups)>=2
    until=max(control(r)["leader_until_ms"].values(),default=0)
    n=len(c.cfg["streams"])
    with contextlib.closing(c.connect()) as conn:
        layout=placement(c,conn,"points",boundaries(n*1000000,n),True)
        keys=[layout.index(d[g]["group"]["name"])*1000000+42 for g in groups[:2]]
        conn.sql("INSERT INTO points VALUES "+",".join(f"({k},{k*7})" for k in keys),"seed")
    print("hot groups",groups[:2],"keys",keys,"source",source)
    while time.time()*1000<until:
        time.sleep(.25)
    change(c,"resume","leader")
    init=fresh(c)
    successes=[]
    failures=[]
    def drive(stop,worker):
        with contextlib.closing(c.connect(worker%len(c.nodes)+1)) as conn:
            idx=worker
            while not stop.is_set():
                k=keys[idx%2]
                start=time.monotonic()
                try:
                    resp=conn.sql(f"SELECT v FROM points WHERE id={k}")
                except (AssertionError,OSError,http.client.HTTPException) as e:
                    if isinstance(e,AssertionError) and "1205" not in str(e):
                        raise
                    failures.append((start,str(e)[:120]))
                    time.sleep(.01)
                    continue
                assert resp["rows"]==[[k*7]],resp
                successes.append((start,(time.monotonic()-start)*1000))
                idx+=1
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        def start():
            stop=threading.Event()
            return stop,[pool.submit(drive,stop,i) for i in range(8)]
        def finish(stop,jobs):
            stop.set()
            for task in jobs:
                task.result(timeout=15)
        burst=start()
        time.sleep(.8)
        finish(*burst)
        time.sleep(4)
        assert revision(status(c))==revision(init)
        print("short burst, no handoff",len(successes))
        sustained=start()
        try:
            samples=[]
            def moved(r,b):
                if b.get("nodes"):
                    samples.append((time.monotonic(),active_peaks(b),b["candidate"]))
                return control(r)["transfers"]>control(init)["transfers"] and b.get("nodes")
            result=wait(c,moved,"hot",45)
            last=status(c,control(result)["last_balance"])["job"]
            decision=last["request"]["intent"]["Balance"]
            assert decision["reason"]=="LeaderLoad",decision
            assert str(decision["group"]) in groups[:2] and decision["source"]==source
            assert last["election"]["actual"][1]["term"]>decision["term"] and phase(last)=="Completed"
            assert view(result)["groups"][str(decision["group"])]["node"]==decision["target"]
            switched=time.monotonic()
            after=[]
            for _ in range(5):
                time.sleep(1)
                b=view(status(c))
                if b.get("nodes"):
                    after.append(active_peaks(b))
                    assert b["groups"][str(decision["group"])]["node"]==decision["target"]
            print("handoff",decision,"post peaks",after,flush=True)
        finally:
            finish(*sustained)
    before=sorted(v for t,v in successes if switched-6 <= t < switched-2)
    after_lat=sorted(v for t,v in successes if t>=switched)
    assert before and after_lat and after
    print("hot verified",len(successes),"retryable",len(failures),
          "P99 ms before/after",before[int(len(before)*.99)],after_lat[int(len(after_lat)*.99)])
    (c.dir/"hot.json").write_text(json.dumps(dict(transition=switched,latencies=successes,
                   failures=failures,before=samples,post=after,verified=last)))


def main():
    p=argparse.ArgumentParser()
    p.add_argument("binary")
    p.add_argument("--nodes",type=int,default=5)
    p.add_argument("--groups",type=int,default=12)
    p.add_argument("--mode",choices=["strict","balanced"],default="balanced")
    p.add_argument("--scenario",choices=["equal","store","hot","zone","interrupt","preempt"],default="equal")
    a=p.parse_args()
    c=Cluster(a.binary,n=a.nodes,groups=a.groups,mode=a.mode)
    c.sponsor=1
    for i,n in enumerate(c.cfg["nodes"]):
        n["zone"]=f"z{i}"
    for g in c.cfg["streams"]:
        c.cfg["streams"][g]=[1,2,3]
    c.cfg["scheduling"]={"stable_ms":1800,"cooldown_ms":8000,"offline_grace_ms":4500,
                         "min_improvement_percent":15,"transfer_timeout_ms":6000}
    if a.scenario=="zone":
        assert a.nodes==5
        c.cfg["nodes"][3]["zone"]="z0"
        c.cfg["nodes"][4]["zone"]="z2"
    if a.scenario=="interrupt":
        assert a.nodes==3 and a.groups>=6
        c.cfg["scheduling"].update(transfer_timeout_ms=3000)
    if a.scenario=="hot":
        assert a.nodes==3
        c.cfg["scheduling"].update(stable_ms=3200,cooldown_ms=12000,min_improvement_percent=10)
    c.file.write_text(json.dumps(c.cfg))
    with c:
        {"equal":equal,"store":store,"hot":hot,"zone":zone,"interrupt":interrupt,"preempt":preempt}[a.scenario](c)


if __name__=="__main__":
    main()
