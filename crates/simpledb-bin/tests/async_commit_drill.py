"""Check two-Cell transfers through coordinator loss and competing lock recovery."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import http.client
import http.server
import json
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time

from preproduction import Cluster, HttpError, call, eventually, log, port, query, url


class ClockGate(http.server.ThreadingHTTPServer):
    """Use a real TSO, holding the writer below the next read timestamp."""
    def __init__(self, clock):
        super().__init__(("127.0.0.1", 0), ClockHandler)
        self.clock = clock
        self.armed = False
        self.fail_advance = True
        self.coordinator_lost = False
        self.attempts = []
        self.starts = set()
        self.reader = None
        self.writer_port = None
        self.writer_alloc = threading.Lock()
        self.resolvers = set()
        self.serial = threading.Lock()
        self.prewritten = threading.Event()
        self.resolving = threading.Event()
        self.competing = threading.Event()
        self.release_coordinator = threading.Event()
        self.release_resolvers = threading.Event()


@contextmanager
def h2_bridge(backend):
    # Router RPCs prefer gRPC, then h2c. Decline gRPC before dispatch and
    # keep the h2c connection alive even while a Cell is deliberately paused.
    with tempfile.TemporaryDirectory(prefix="simpledb-gate-") as tmp:
        frontend = port()
        config = Path(tmp) / "haproxy.cfg"
        config.write_text(f"""global
    nbthread 1
defaults
    mode http
    retries 0
    timeout connect 2s
    timeout client 40s
    timeout server 40s
listen gate
    bind 127.0.0.1:{frontend}
    http-request set-header X-Fixture-Client %[src_port]
    http-request return status 404 if {{ req.hdr(content-type) -m beg application/grpc }}
    server fixture 127.0.0.1:{backend}
""")
        with subprocess.Popen(["haproxy", "-db", "-f", config]) as proxy:
            def ready():
                if proxy.poll() is not None:
                    raise AssertionError("HTTP/2 test proxy exited")
                with socket.create_connection(("127.0.0.1", frontend), timeout=.5):
                    return True
            try:
                eventually(ready, timeout=5)
                yield frontend
            finally:
                proxy.terminate()


@contextmanager
def running(server):
    with server, h2_bridge(server.server_port) as frontend:
        server.router_port = frontend
        thread = threading.Thread(target=server.serve_forever, args=(.05,), daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.coordinator_lost = True
            server.shutdown()
            thread.join()


def route_cell(router, index, endpoint):
    call(router, "/v1/router/cells", {"cell_id": f"cell-{index+1}", "primary_url": url(endpoint),
                                      "replica_urls": []})


class FixtureHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def forward(self, target, body):
        conn = http.client.HTTPConnection("127.0.0.1", target, timeout=3)
        try:
            conn.request(self.command, self.path, body, {"Content-Type": self.headers.get_content_type()})
            resp = conn.getresponse()
            return resp.status, resp.read()
        finally:
            conn.close()

    def reply(self, code, data):
        try:
            self.send_reply(code, data)
        except (BrokenPipeError, ConnectionResetError):
            # In-flight Cell and clock calls lose their reader when the
            # scenario deliberately stops the coordinator.
            if not self.server.coordinator_lost:
                raise

    def send_reply(self, code, data):
        self.send_response(code)
        self.send_header("Connection", "close")
        self.send_header("Content-Type", self.headers.get_content_type())
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)


class ClockHandler(FixtureHandler):
    def do_POST(self):
        gate = self.server
        body = self.rfile.read(int(self.headers["Content-Length"]))
        client = self.headers["X-Fixture-Client"]
        if gate.writer_port is None:
            gate.writer_port = client
        if (gate.armed and client == gate.writer_port and self.path.endswith("/alloc")
                and not gate.release_coordinator.is_set()):
            # A concurrent SafeTs allocation can raise the writer's confirmed
            # floor before prewrite returns, bypassing the /advance fault.
            with gate.writer_alloc:
                if gate.starts and gate.prewritten.wait(.2):
                    return self.reply(503, b"")
                code, data = self.forward(gate.clock, body)
                batch = json.loads(data)
                with gate.serial:
                    # One allocation reserves each timestamp and its odd commit slot.
                    gate.starts.update(batch["first_ts"] + 2 * i for i in range(batch["count"]))
                # Read a different key on this partition before returning the allocation.
                query(gate.reader, "SELECT v FROM bank WHERE id=4")
                if gate.prewritten.is_set():
                    return self.reply(503, b"")
                return self.reply(code, data)
        if gate.armed and self.path.endswith("/advance"):
            with gate.serial:
                gate.attempts.append(json.loads(body)["min_ts"])
                attempt = len(gate.attempts)
            gate.prewritten.set()
            if attempt == (6 if gate.fail_advance else 1):
                gate.release_coordinator.wait(4.8)
                if gate.coordinator_lost:
                    self.close_connection = True
                    return
            if gate.fail_advance:
                return self.reply(503, b"")
        self.reply(*self.forward(gate.clock, body))


class ResolutionHandler(FixtureHandler):
    """Stop the reader before its primary lock decision reaches the actual Cell."""
    def do_GET(self):
        self.reply(*self.forward(self.server.target, None))

    def do_POST(self):
        gate = self.server.gate
        body = self.rfile.read(int(self.headers["Content-Length"]))
        # ResolveLock carries the original start_ts and chosen commit_ts next
        # to each other, encoded by bincode. A reader can skip /advance when
        # it already holds a newer timestamp.
        if gate.attempts and not gate.release_resolvers.is_set():
            chosen = gate.attempts[0].to_bytes(8, "little")
            with gate.serial:
                match = any(start.to_bytes(8, "little") + chosen in body for start in gate.starts)
                if match:
                    gate.resolvers.add(self.headers["X-Fixture-Client"])
                    if len(gate.resolvers) >= 2:
                        gate.competing.set()
                    gate.resolving.set()
            if match:
                gate.release_resolvers.wait(4.8)
        self.reply(*self.forward(self.server.target, body))


def locks(c, i):
    values = [int(line.split()[-1]) for line in call(c.cells[i], "/v1/metrics").splitlines()
              if line.startswith("simpledb_dist_pending_locks{")]
    assert values
    return sum(values)


class CellHandler(FixtureHandler):
    """Withhold a real Cell reply after the lock transition has persisted."""
    def do_GET(self):
        self.reply(*self.forward(self.server.target, None))

    def do_POST(self):
        gate = self.server
        body = self.rfile.read(int(self.headers["Content-Length"]))
        # Serialize this Router's calls at the fixture so background SafeTs
        # replies cannot be mistaken for the prewrite or commit acknowledgement.
        with gate.serial:
            code, result = self.forward(gate.target, body)
            count = locks(gate.cluster, gate.index)
            lost = not gate.applied.is_set() and (gate.pending, count) == gate.transition
            gate.pending = count
            if lost:
                gate.applied.set()
        if lost:
            gate.release.wait(12)
            self.close_connection = True
            return
        self.reply(code, result)


def expect_unavailable(write, timeout=4):
    try:
        write.result(timeout=timeout)
    except HttpError as err:
        assert err.status == 503, err
    else:
        raise AssertionError("transaction unexpectedly acknowledged")


def lose_reply(c, gate, race, transfer):
    a, b = c.routers
    commit = race == "lost_commit_reply"
    recovery_first = race == "lost_prewrite_after_recovery"
    index = 2 if race == "lost_secondary_prewrite" else 1
    if recovery_first:
        # Range predicates take the staged transaction path instead of the
        # point-update fast path. Both accounts are still in the same table.
        transfer = {"statements": [{"sql": "UPDATE bank SET v=v-10 WHERE id<2"},
                                   {"sql": "UPDATE bank SET v=v+10 WHERE id>1"}]}

    with running(http.server.ThreadingHTTPServer(("127.0.0.1", 0), CellHandler)) as cell:
        cell.cluster, cell.index, cell.target = c, index, c.cells[index]
        cell.serial, cell.applied, cell.release = threading.Lock(), threading.Event(), threading.Event()
        cell.coordinator_lost = False
        cell.pending = 0
        cell.transition = (1, 0) if commit else (0, 1)
        route_cell(a, index, cell.router_port)
        with ThreadPoolExecutor(max_workers=1) as pool:
            write = pool.submit(call, a, "/v1/tx/batch", transfer, timeout=16)
            try:
                assert cell.applied.wait(4), "Cell did not reach the required lock transition"
                if commit:
                    response, _ = write.result(timeout=3)
                    assert locks(c, 1) == 0 and locks(c, 2) == 1
                    cell.coordinator_lost = True
                    c.stop(a)
                    cell.release.set()
                    c.router(0, tso=url(gate.router_port))
                    snap = {"sql": "SELECT id,v FROM bank ORDER BY id", "as_of_lsn": response["commit_lsn"]}
                    assert call(b, "/v1/query", snap)[0]["rows"] == [[1, 90], [2, 110]]
                else:
                    eventually(lambda: locks(c, 1) == locks(c, 2) == 1, timeout=3)
                    if recovery_first:
                        # A reader resolves the expired lock set while the writer
                        # is still waiting for the primary prewrite response.
                        time.sleep(3.1)
                        assert query(b, "SELECT v FROM bank WHERE id=2", timeout=4)["rows"] == [[110]]
                        assert locks(c, 1) == locks(c, 2) == 0
                        assert not write.done()
                    cell.release.set()
                    expect_unavailable(write)
                    assert locks(c, 1) == 0
                    route_cell(a, index, cell.target)
            finally:
                cell.release.set()


def delayed_prewrite(c, race, transfer):
    """Hold one process beyond the real 30s RPC deadline with the other leg prewritten."""
    primary = race == "late_primary"
    process = c.processes[c.cells[1 if primary else 2]]
    with ThreadPoolExecutor(max_workers=1) as pool:
        process.send_signal(signal.SIGSTOP)
        try:
            started = time.monotonic()
            write = pool.submit(call, c.routers[0], "/v1/tx/batch", transfer, timeout=70)
            eventually(lambda: locks(c, 2 if primary else 1) == 1, timeout=3)
            if primary:
                time.sleep(31)
                assert locks(c, 2) == 1, "secondary rolled back without a primary decision"
            else:
                expect_unavailable(write, timeout=35)
                assert time.monotonic() - started >= 29, "failed before the RPC timeout"
                assert locks(c, 1) == 0
        finally:
            process.send_signal(signal.SIGCONT)
        if primary:
            expect_unavailable(write)


def after_prewrite(c, gate, race, transfer):
    """Lose a coordinator before or after a client acknowledgement, then race recovery."""
    a, b = c.routers
    offline = {"ack_primary_offline": 1, "ack_secondary_offline": 2}.get(race)
    gate.fail_advance = False
    with ThreadPoolExecutor(max_workers=2) as pool:
        write = pool.submit(call, a, "/v1/tx/batch", transfer, timeout=18)
        try:
            assert gate.prewritten.wait(4)
            assert locks(c, 1) == locks(c, 2) == 1
            if offline:
                # The decision is still blocked at the real TSO. No phase-two
                # request can have reached the stopped participant.
                c.stop(c.cells[offline])
                gate.release_coordinator.set()
                response, headers = write.result(timeout=4)
                assert response["commit_lsn"] == int(headers["x-db-global-ts"]) == gate.attempts[0]
                assert "simpledb_dist_tx_2pc_async_total 1" in call(a, "/v1/metrics").splitlines()
                if offline == 2:
                    eventually(lambda: locks(c, 1) == 0, timeout=3)
                else:
                    assert locks(c, 2) == 1
                c.stop(a)
            else:
                gate.coordinator_lost = True
                c.stop(a)
                gate.release_coordinator.set()
                try:
                    write.result(timeout=3)
                except (ConnectionError, http.client.RemoteDisconnected):
                    pass
                else:
                    raise AssertionError("unexpected response from terminated coordinator")
            c.router(0, tso=url(gate.router_port))
            if offline == 2:
                # Preserve the primary decision under newer commits on the same key.
                gate.armed = False
                for delta in ("+1", "-1"):
                    query(b, f"UPDATE bank SET v=v{delta} WHERE id=1")
            if offline:
                c.primary(offline)
                assert locks(c, offline) == 1
            if offline != 2:
                for reader in (a, b):
                    route_cell(reader, 1, gate.resolution_port)
                time.sleep(3.1)
                one = pool.submit(query, a, "SELECT v FROM bank WHERE id=1", timeout=10)
                assert gate.resolving.wait(2), "first resolver did not propose a decision"
                two = pool.submit(query, b, "SELECT v FROM bank WHERE id=2", timeout=10)
                assert gate.competing.wait(2), "second resolver did not propose a decision"
                assert len(set(gate.attempts)) == 1, gate.attempts
                gate.release_resolvers.set()
                assert one.result()["rows"] == [[90]] and two.result()["rows"] == [[110]]
            else:
                assert query(b, "SELECT v FROM bank WHERE id=2")["rows"] == [[110]]
            if offline:
                # The commit boundary returned to the caller must include both legs.
                history = {"sql": "SELECT id,v FROM bank ORDER BY id", "as_of_lsn": gate.attempts[0]}
                assert call(b, "/v1/query", history)[0]["rows"] == [[1, 90], [2, 110]]
        finally:
            gate.release_coordinator.set()
            gate.release_resolvers.set()


def drill(c, gate, race):
    a, b = c.routers
    for i in range(3):
        c.primary(i)
    # Establish the coordinator's h2c connection before the second Router
    # starts. Both use exactly the same TSO URL and bootstrap identity.
    gate.reader = b
    c.router(0, tso=url(gate.router_port))
    query(a, "CREATE TABLE bank(id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
    assert [r[2] for r in query(a, "SHOW PARTITIONS FROM bank")["rows"]] == ["cell-1", "cell-2", "cell-3"]
    for k in (1, 2):
        query(a, f"INSERT INTO bank VALUES ({k},100)")

    def balances(router):
        return query(router, "SELECT id,v FROM bank ORDER BY id")["rows"]

    c.router(1, tso=url(gate.router_port))
    initial = [[1, 100], [2, 100]]
    assert balances(b) == initial
    transfer = {"statements": [{"sql": "UPDATE bank SET v=v-10 WHERE id=1"},
                               {"sql": "UPDATE bank SET v=v+10 WHERE id=2"}]}
    expected = [[1, 90], [2, 110]]
    if race.startswith("lost_"):
        lose_reply(c, gate, race, transfer)
        if race in ("lost_primary_prewrite", "lost_secondary_prewrite"):
            expected = initial
    elif race.startswith("late_"):
        index = 1 if race == "late_primary" else 2
        with h2_bridge(c.cells[index]) as frontend:
            route_cell(a, index, frontend)
            try:
                delayed_prewrite(c, race, transfer)
            finally:
                route_cell(a, index, c.cells[index])
        expected = initial
    else:
        with running(http.server.ThreadingHTTPServer(("127.0.0.1", 0), ResolutionHandler)) as primary:
            primary.target, primary.gate, primary.coordinator_lost = c.cells[1], gate, False
            gate.resolution_port = primary.router_port
            gate.armed = True
            if race in ("ack_primary_offline", "ack_secondary_offline", "coordinator_lost"):
                after_prewrite(c, gate, race, transfer)
            else:
                rollback_race(c, gate, race, transfer)
                if race == "rollback_first":
                    expected = initial
            for p in (a, b):
                route_cell(p, 1, primary.target)
    for router in (a, b):
        assert (rows := balances(router)) == expected, rows
    assert locks(c, 1) == locks(c, 2) == 0
    for i in (1, 2):
        c.stop(c.cells[i])
    for i in (1, 2):
        c.primary(i)
    assert locks(c, 1) == locks(c, 2) == 0
    assert balances(a) == balances(b) == expected
    gate.armed = False
    call(a, "/v1/tx/batch", transfer)
    assert "simpledb_dist_tx_2pc_async_total 1" in call(a, "/v1/metrics").splitlines()
    assert balances(b) == [[1, expected[0][1] - 10], [2, expected[1][1] + 10]]
    log(stage="async_recovery", race=race, after_restart=expected, after_next_transfer=balances(a))


def rollback_race(c, gate, race, transfer):
    a, b = c.routers
    with ThreadPoolExecutor(max_workers=2) as pool:
        write = pool.submit(call, a, "/v1/tx/batch", transfer, timeout=18)
        try:
            assert gate.prewritten.wait(3), "transfer did not reach prewrite"
            assert locks(c, 1) == locks(c, 2) == 1
            route_cell(b, 1, gate.resolution_port)
            time.sleep(3.1)  # Router lock TTL is three seconds.
            read = pool.submit(query, b, "SELECT v FROM bank WHERE id=1", timeout=12)
            assert gate.resolving.wait(1.5), "reader did not inspect the expired lock set"
            assert len(set(gate.attempts)) == 1, gate.attempts
            if race == "commit_first":
                gate.release_resolvers.set()
                assert read.result(timeout=2)["rows"] == [[90]]
                assert locks(c, 1) == locks(c, 2) == 0
            elif race == "primary_offline":
                c.stop(c.cells[1])
            else:
                c.stop(c.cells[2])
            gate.release_coordinator.set()
            expect_unavailable(write)
            if race == "rollback_first":
                assert locks(c, 1) == 0
                c.primary(2)
                assert locks(c, 2) == 1
                primary = c.processes[c.cells[1]]
                primary.send_signal(signal.SIGSTOP)
                try:
                    gate.release_resolvers.set()
                    time.sleep(.18)
                    pending = locks(c, 2)
                finally:
                    primary.send_signal(signal.SIGCONT)
                assert read.result()["rows"] == [[100]]
            elif race == "primary_offline":
                assert locks(c, 2) == 1, "uncertain primary outcome caused secondary rollback"
                c.primary(1)
                gate.release_resolvers.set()
                assert read.result()["rows"] == [[90]]
        finally:
            gate.release_resolvers.set()
            gate.release_coordinator.set()
    if race == "rollback_first":
        assert pending == 1, "secondary was finalized while the primary was unavailable"


def run(args, race):
    with tempfile.TemporaryDirectory(prefix="simpledb-async-") as tmp:
        c = Cluster(Path(tmp), args)
        try:
            clock = port()
            eventually(c.spawn(clock, [args.bin, "tso", "--listen", f"127.0.0.1:{clock}"]))
            with running(ClockGate(clock)) as gate:
                drill(c, gate, race)
        finally:
            c.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", required=True)
    parser.add_argument("--include-timeouts", action="store_true",
                        help="also hold each participant beyond the 30s RPC deadline")
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions required")
    races = ["rollback_first", "commit_first", "primary_offline", "ack_primary_offline",
             "ack_secondary_offline", "coordinator_lost", "lost_primary_prewrite",
             "lost_secondary_prewrite", "lost_prewrite_after_recovery", "lost_commit_reply"]
    if args.include_timeouts:
        races.extend(["late_primary", "late_secondary"])
    for race in races:
        run(args, race)
