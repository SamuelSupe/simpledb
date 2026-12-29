"""Run against a private SIMPLEDB_TEST_S3 prefix and the native binary."""

import argparse
import json
import os
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

from native_cluster import Cluster


def counters(cluster):
    nodes = [cluster.status(i) for i in cluster.nodes]
    return (
        sum(p["conditional"] for n in nodes for p in n["pipelines"].values()),
        sum(n["clock"]["refresh_skipped"] for n in nodes),
    )


def current_points(cluster):
    return sum(g["overlap"]["points"] for node in cluster.nodes
               for g in cluster.status(node)["groups"] if g["group"] != 1)


def check_stats(cluster, restart):
    def schema():
        return max(stream["schema"] for node in cluster.nodes
                   for stream in cluster.status(node)["streams"].values())

    stats_query = ("SELECT cardinality FROM information_schema.statistics "
                   "WHERE table_name='stats_test' AND index_name='PRIMARY'")
    rows_query = "SELECT table_rows FROM information_schema.tables WHERE table_name='stats_test'"
    with closing(cluster.connect(1)) as a, closing(cluster.connect(2)) as b:
        if restart:
            assert b.sql(stats_query)["rows"] == [[2]]
            assert b.sql(rows_query)["rows"] == [[3]]
            a.sql("ALTER TABLE stats_test ADD COLUMN extra INT")
            assert b.sql(stats_query)["rows"] == [[0]]
            assert b.sql(rows_query)["rows"] == [[3]]
            return
        a.sql("CREATE TABLE stats_test (id INT PRIMARY KEY)")
        a.sql("INSERT INTO stats_test VALUES (1),(2)")
        assert b.sql(stats_query)["rows"] == [[0]]
        assert b.sql(rows_query)["rows"] == [[2]]
        before = schema()
        tx = b.call("/v1/tx/begin", {})["tx_id"]
        b.sql("INSERT INTO stats_test VALUES (3)", tx_id=tx)
        a.sql("ANALYZE TABLE stats_test")
        assert schema() == before, "updating statistics fenced a concurrent transaction"
        b.call("/v1/tx/commit", {"tx_id": tx})
        assert b.sql(stats_query)["rows"] == [[2]]
        assert b.sql(rows_query)["rows"] == [[3]]
        assert a.sql("SELECT COUNT(*) FROM stats_test")["rows"] == [[3]]


def check_session_shadow(client, key):
    # A split HTTP/1.1 body must leave the connection usable for the first SQL request.
    def fragments():
        yield b"{"
        time.sleep(0.02)
        yield b"}"

    client.request("POST", "/v1/sessions", fragments(),
                   {"Content-Type": "application/json", "Content-Length": "2"})
    connection = client.sock
    response = client.getresponse()
    opened = json.loads(response.read())
    assert response.status == 200, opened
    sid = opened["session_id"]

    def local(sql):
        return client.call("/v1/query", {"sql": sql}, {"X-DB-Session-ID": sid})

    point = f"SELECT v FROM ins WHERE k={key}"
    local("CREATE TEMPORARY TABLE ins (k INT PRIMARY KEY, v INT, UNIQUE KEY local_v(v))")
    assert client.sock is connection, "opening the session closed the HTTP connection"
    local(f"INSERT INTO ins VALUES ({key},77),({key+1},88)")
    assert local(point)["rows"] == [[77]]
    assert local("SELECT COUNT(*) FROM ins")["rows"] == [[2]]
    assert local("WITH x AS (SELECT * FROM ins) SELECT v FROM x ORDER BY k")["rows"] == [[77], [88]]
    assert local("SHOW PARTITIONS FROM ins")["rows"] == []
    assert any(r[2] == "local_v" for r in local("SHOW INDEX FROM ins")["rows"])
    assert client.sql(point)["rows"] == [[11]]
    local("DROP TEMPORARY TABLE ins")
    assert local(point)["rows"] == [[11]]
    client.request("DELETE", f"/v1/sessions/{sid}")
    response = client.getresponse()
    response.read()
    assert response.status in (200, 204)


def race(cluster, key):
    ready = threading.Barrier(3, timeout=15)

    def insert(node):
        with closing(cluster.connect(node)) as client:
            ready.wait()
            client.request("POST", "/v1/query", json.dumps({
                "sql": f"INSERT INTO ins VALUES({key},{node})"
            }), {"Content-Type": "application/json"})
            response = client.getresponse()
            body = json.loads(response.read())
            if response.status == 200:
                assert body["rows_affected"] == 1, body
                return node, client.last_receipt, body["lsn"]
            assert response.status == 409 and body["error"]["code"] in (1020, 1062), body
            return None

    with ThreadPoolExecutor(3) as pool:
        results = list(pool.map(insert, (1, 2, 3)))
    winners = [r for r in results if r]
    assert len(winners) == 1, results
    winner, receipt, lsn = winners[0]
    with closing(cluster.connect(winner % 3 + 1)) as observer:
        observer.receipt(receipt, lsn)
        assert observer.sql(f"SELECT v FROM ins WHERE k={key}")["rows"] == [[winner]]
    return receipt, lsn


def exercise(cluster, enabled, offset, receipts, replays):
    with closing(cluster.connect()) as a, closing(cluster.connect(2)) as b:
        # Reopen exactly the same Raft volumes with the opposite settings.
        for tx, lsn in receipts.items():
            b.receipt(tx, lsn)
        for sql, key, lsn in replays:
            assert b.sql(sql, key)["lsn"] == lsn
        if not offset:
            a.sql("CREATE TABLE ins (k INT PRIMARY KEY, v INT) PARTITION BY RANGE(k) "
                  "(PARTITION p1 VALUES LESS THAN (100), PARTITION p2 VALUES LESS THAN (200), "
                  "PARTITION p3 VALUES LESS THAN (300))")

        before = counters(cluster)
        sql = f"INSERT INTO ins VALUES({offset},10)"
        first = a.sql(sql)
        original = a.last_receipt
        assert original and first["rows_affected"] == 1
        receipts[original] = first["lsn"]
        b.receipt(original, first["lsn"])
        dup = b.call("/v1/query", {"sql": sql}, status=409)
        assert dup["error"]["code"] == 1062, dup
        b.sql(f"DELETE FROM ins WHERE k={offset}")
        second = a.sql(f"INSERT INTO ins VALUES({offset},11)")
        assert second["lsn"] > first["lsn"] and a.last_receipt != original
        before_point = current_points(cluster)
        assert b.sql(f"SELECT v FROM ins WHERE k={offset}")["rows"] == [[11]]
        after_point = current_points(cluster)
        assert (after_point > before_point) == enabled, (before_point, after_point, enabled)
        assert b.sql(f"SELECT v FROM ins WHERE k={offset}", as_of_lsn=first["lsn"])["rows"] == [[10]]
        assert current_points(cluster) == after_point, "historical read tagged as a current point"
        check_session_shadow(a, offset)
        tx, lsn = race(cluster, offset + 1)
        receipts[tx] = lsn
        after = counters(cluster)
        if enabled:
            assert after[0] >= before[0] + 4 and after[1] >= before[1] + 3, (before, after)
        else:
            assert after == before, (before, after)

        # These paths must retain generic duplicate checks and script snapshots.
        sql = f"INSERT INTO ins VALUES({offset + 2},12)"
        key = f"explicit-{offset}"
        committed = a.sql(sql, key)
        assert b.sql(sql, key)["lsn"] == committed["lsn"]
        replays.append((sql, key, committed["lsn"]))
        mismatch = b.call("/v1/query", {"sql": sql.replace(",12)", ",99)")},
                          {"Idempotency-Key": key}, status=400)
        assert mismatch["error"]["code"] == 1054, mismatch
        fixed = f"client-transaction-{offset}"
        fixed_result = b.call("/v1/query", {"sql": f"INSERT INTO ins VALUES({offset + 3},13)"},
                              {"X-SimpleDB-Tx-Id": fixed})
        assert b.last_receipt == fixed
        a.receipt(fixed, fixed_result["lsn"])
        receipts[fixed] = fixed_result["lsn"]
        script = a.sql(f"INSERT INTO ins VALUES({offset + 4},14); "
                       f"SELECT v FROM ins WHERE k={offset + 4}")
        assert script["results"][-1]["rows"] == [[14]], script
        tx = a.call("/v1/tx/begin", {})["tx_id"]
        a.sql(f"INSERT INTO ins VALUES({offset + 5},15)", tx_id=tx)
        a.call("/v1/tx/rollback", {"tx_id": tx})
        assert b.sql(f"SELECT v FROM ins WHERE k={offset + 5}")["rows"] == []
        assert counters(cluster) == after

        # A duplicate still uses the generic check. Its zero-row commit writes
        # a receipt, so lazy refresh can retire the final statement's snapshot.
        ignored = a.sql(f"INSERT IGNORE INTO ins VALUES({offset},999)")
        assert ignored["rows_affected"] == 0 and a.last_receipt, ignored
        b.receipt(a.last_receipt, ignored["lsn"])
        receipts[a.last_receipt] = ignored["lsn"]
        assert b.sql(f"SELECT v FROM ins WHERE k={offset}")["rows"] == [[11]]
        final = counters(cluster)
        assert final == (after[0], after[1] + int(enabled)), (after, final, enabled)
        print("conditional", enabled, "admissions and retired frames", final, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    args = parser.parse_args()
    receipts, replays = {}, []
    with tempfile.TemporaryDirectory(prefix="simpledb-conditional-") as root:
        cluster = Cluster(args.binary, root)
        opts = ("conditional,guarded,prepare,double,point,ready,lazy_refresh,seal_notify,"
                "read_reply,point_queue,ready_read_overlap,overlap_commit_hint")
        for i, flags in enumerate(("", opts, "")):
            os.environ["SIMPLEDB_NATIVE_OPTIMIZATIONS"] = flags
            with cluster:
                if i < 2:
                    check_stats(cluster, i == 1)
                exercise(cluster, bool(flags), i * 100, receipts, replays)
                nodes = [cluster.status(peer) for peer in cluster.nodes]
                for n in nodes:
                    assert {k for k, v in n["optimizations"].items() if v} == set(filter(None, flags.split(",")))
                replies = sum(n["read_replies"] for n in nodes)
                assert (replies > 0) == bool(flags), (flags, replies)


if __name__ == "__main__":
    main()
