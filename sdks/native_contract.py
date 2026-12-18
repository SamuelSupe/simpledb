"""Run a client test against a deterministic two-generation HTTP endpoint.

Pass a command after this script. Only the standard library is required.
One instance per test process, listening exclusively on the loopback interface.
"""

import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import subprocess
import sys
import threading

CLUSTER = "415beb65-3801-4cdf-8f50-7a9ed08f331e"
HIGH = 471234935382867969  # intentionally not exactly representable as a JS number


class Endpoint(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def reply(self, data, status=200, lsn=None, generation=None):
        body = data if isinstance(data, bytes) else json.dumps(data, separators=(",", ":")).encode()
        with contextlib.suppress(ConnectionError):
            self.send_response(status)
            self.send_header("content-type","application/x-ndjson" if isinstance(data,bytes) else "application/json")
            self.send_header("content-length",str(len(body)))
            self.send_header("x-db-cluster-uuid",CLUSTER)
            self.send_header("x-db-generation",str(generation or self.server.generation))
            if lsn is not None:
                self.send_header("x-db-lsn", str(lsn))
            self.end_headers()
            self.wfile.write(body)

    def do_GET(self):
        if self.path == "/v1/identity":
            if self.server.generation == 2:
                # In retry mode the first discovery triggers retirement. The
                # *next* discovery is explicit reconnection, after retirement.
                self.server.discovered_new += 1
                if self.server.discovered_new > int(bool(os.getenv("SIMPLEDB_TEST_RETRY"))):
                    self.server.changed.set()
            self.reply(dict(cluster_uuid=CLUSTER,generation=self.server.generation))
        else:
            self.reply({},404)

    def do_POST(self):
        s=self.server
        req=json.loads(self.rfile.read(int(self.headers.get("content-length","0"))) or b"{}")
        sql=req.get("sql","")
        g=s.generation
        key=self.headers.get("idempotency-key")
        event=(g,self.path,sql,key,self.headers.get("x-db-min-lsn"))
        s.events.append(event)
        if self.headers.get("x-db-cluster-uuid")!=CLUSTER or self.headers.get("x-db-generation")!=str(g):
            s.failed.append(event)
            self.reply(dict(error=dict(code="GENERATION_MISMATCH",retryable=False)),409,HIGH+10000)
            return
        if self.path=="/v1/tx/begin":
            self.reply(dict(tx_id="old-token",read_lsn=HIGH,expires_in_secs=90,node_role="primary"),lsn=HIGH)
            return
        if self.path=="/v1/recovery/lookup":
            if not (g==2 and req.get("source")==dict(cluster_uuid=CLUSTER,generation=1)):
                s.failed.append(event)
            self.reply(dict(state="found",source=req.get("source"),source_lsn=HIGH,result={"lsn":HIGH}),lsn=HIGH)
            return
        if self.path=="/v1/query/stream":
            nd=json.dumps(dict(columns=[],lsn=HIGH,node_role="primary",rows_affected=0))
            self.reply((nd+"\n[1]\n[2]\n").encode(),lsn=HIGH)
            return
        if self.path=="/v1/tx/rollback" or sql=="SELECT forbidden":
            s.failed.append(event)
            self.reply({},400)
            return
        if sql=="SELECT check_floor" and self.headers.get("x-db-min-lsn")!=str(HIGH):
            s.failed.append(event)
        if sql=="SELECT fresh" and self.headers.get("x-db-min-lsn") not in (None,"0"):
            s.failed.append(event)
        if self.path == "/v1/tx/commit":
            # First retry goes to another leader of the same generation. A
            # second ambiguous reply can race with a generation change.
            if not key or (s.commit_key is not None and s.commit_key != key):
                s.failed.append(event)
            if s.commit_key is None or os.getenv("SIMPLEDB_TEST_RETRY"):
                if s.commit_key is not None:
                    s.generation = 2
                s.commit_key = key
                self.reply(dict(error=dict(code=1205, sql_state="HY000", message="try again", retryable=True)),
                           status=503, generation=g)
                return
        if sql=="SELECT stale" or sql.startswith("UPDATE generation") or self.path=="/v1/tx/commit":
            s.generation=2
            if sql!="SELECT stale":
                self.reply(dict(error=dict(code="GENERATION_MISMATCH",message="retired",retryable=False)),409,HIGH+200)
                return
        if sql=="SELECT delayed":
            s.waiting.set()
            if not s.changed.wait(10):
                s.failed.append(event)
        if sql=="SELECT barrier":
            if not s.waiting.wait(10):
                s.failed.append(event)
        wm=HIGH+400 if sql in ("SELECT delayed","SELECT stale") else HIGH if g==1 else 7
        self.reply(dict(columns=[],rows=[],rows_affected=0,last_insert_id=None,lsn=wm,node_role="primary",execution_ms=1),lsn=wm,generation=1 if sql=="SELECT delayed" else s.generation)


def main(argv):
    with ThreadingHTTPServer(("127.0.0.1",0),Endpoint) as s:
        s.generation=1
        s.discovered_new = 0
        s.commit_key = None
        s.changed=threading.Event()
        s.waiting=threading.Event()
        s.events=[]
        s.failed=[]
        threading.Thread(target=s.serve_forever,daemon=True).start()
        try:
            url="http://127.0.0.1:"+str(s.server_port)
            result=subprocess.run(argv,env=dict(os.environ,SIMPLEDB_TEST_NATIVE_URL=url))
            if result.returncode or s.failed or s.generation!=2:
                raise SystemExit(f"client={result.returncode}, violations={s.failed}, events={s.events}")
            print("generation isolation passed",len(s.events),"requests",flush=True)
        finally:
            s.shutdown()

if __name__=="__main__":
    main(sys.argv[1:])
