"""DuckDB SF1 reference, range-partitioned load and ordered result comparison."""

import concurrent.futures
import datetime
import decimal
import http.client
import json
import time
from decimal import Decimal
from pathlib import Path


def query(c, q, headers=None):
    start = time.perf_counter()
    try:
        c.request(
            "POST",
            "/v1/query",
            json.dumps({"sql": q}),
            {
                "Content-Type": "application/json",
                "X-DB-Read-Preference": "primary",
                "X-DB-Durability": "sync",
                **(headers or {}),
            },
        )
        r = c.getresponse()
        body = r.read()
        ms = 1000 * (time.perf_counter() - start)
        x = json.loads(body, parse_float=Decimal)
        if r.status != 200 or x.get("error"):
            e = x.get("error", x)
            return dict(ms=ms, error=str(e)[:600], http=r.status)
        return dict(
            ms=ms,
            rows=x.get("rows") or [],
            affected=x.get("rows_affected"),
            cols=[a["name"] for a in x.get("columns", [])],
            column_meta=x.get("columns", []),
            http=r.status,
        )
    except Exception as exc:
        c.close()
        return dict(ms=1000 * (time.perf_counter() - start), error=repr(exc)[:500])


def checked(c, q):
    r = query(c, q)
    if "error" in r:
        raise RuntimeError(q[:100], r)
    return r


keys = {
    "region": "r_regionkey",
    "nation": "n_nationkey",
    "supplier": "s_suppkey",
    "customer": "c_custkey",
    "part": "p_partkey",
    "partsupp": "ps_partkey,ps_suppkey",
    "orders": "o_orderkey",
    "lineitem": "l_orderkey,l_linenumber",
}


def compare(q, rows):
    expected = q["rows"]
    if len(expected) != len(rows):
        return "row count %s vs %s" % (len(rows), len(expected))
    for i, (got, ref) in enumerate(zip(rows, expected)):
        if len(got) != len(ref):
            return "column count %s vs %s" % (len(got), len(ref))
        for j, (a, b, k) in enumerate(zip(got, ref, q["types"])):
            if a is None or b is None:
                ok = a is b
            elif k.startswith(
                ("DECIMAL", "INTEGER", "BIGINT", "HUGEINT", "DOUBLE", "FLOAT", "SMALLINT", "UBIGINT")
            ):
                try:
                    x, y = Decimal(str(a)), Decimal(str(b))
                    ok = (
                        abs(x - y) <= max(Decimal("0.000001"), abs(y) * Decimal("1e-9"))
                        if k in ("DOUBLE", "FLOAT")
                        else x == y
                    )
                except decimal.InvalidOperation:
                    ok = False
            else:
                ok = str(a) == str(b)
            if not ok:
                return f"row {i+1} column {j+1}: {a!s} vs {b!s}"
    return ""


class Tpch:
    def __init__(self, port: int, out: Path, *, streams=None, partitions=None, workers=4, chunk=200):
        self.streams = sorted(streams or ["ls-0", "ls-1", "ls-2"])
        self.partitions = len(self.streams) if partitions is None else partitions
        self.workers, self.chunk = workers, chunk
        if min(self.workers, self.chunk, self.partitions) < 1:
            raise ValueError("workers, chunk and partitions must be positive")
        self.port = port
        self.out = out
        self.db = out / "tpch.duckdb"
        out.mkdir(exist_ok=True)

    def save(self, p, v):
        (self.out / p).write_text(json.dumps(v, ensure_ascii=False, default=str, indent=1))

    def read(self, p):
        return json.loads((self.out / p).read_text())

    def line(self, p, v):
        with (self.out / p).open("a") as f:
            print(json.dumps(v, ensure_ascii=False, default=str), file=f)

    def connect(self):
        return http.client.HTTPConnection("127.0.0.1", self.port, timeout=120)

    def boundaries(self, lo, hi):
        # REGION has only five rows, even when the cluster hosts 12 LS.
        count = min(self.partitions, hi - lo + 1)
        return [lo + (hi - lo + 1) * i // count for i in range(1, count)]

    @staticmethod
    def ranges(bounds):
        return ",".join(
            f"PARTITION p{i} VALUES LESS THAN ({v})" for i, v in enumerate([*bounds, 2147483647])
        )

    def schema(self):
        # Never overwrite a shared reference when changing topology.
        data = self.read("schema.json")
        for item in data.values():
            _, lo, hi, _ = item["expected"]
            item["bounds"] = self.boundaries(lo, hi)
            prefix = item["ddl"].split("(PARTITION p0 VALUES")[0]
            item["ddl"] = prefix + "(" + self.ranges(item["bounds"]) + ")"
        return data

    def reference(self):
        import duckdb

        if duckdb.__version__ != "1.4.3":
            raise ValueError("requires duckdb 1.4.3")
        if self.db.exists():
            raise FileExistsError(self.db)
        d = duckdb.connect(str(self.db))
        d.execute("SET threads=4")
        try:
            d.execute("LOAD tpch")
        except Exception:
            d.execute("SET custom_extension_repository='https://extensions.duckdb.org'")
            d.execute("INSTALL tpch;LOAD tpch")
        d.execute("CALL dbgen(sf=1)")
        info = {}
        for t, pk in keys.items():
            cols = d.sql("describe " + t).fetchall()
            k = pk.split(",")[0]
            agg = f"select count(*),min({k}),max({k}),sum({k}) from {t}"
            test = list(d.sql(agg).fetchone())
            _, lo, hi, _ = test
            bounds = self.boundaries(lo, hi)
            types = {"INTEGER": "INT", "VARCHAR": "VARCHAR(255)", "BIGINT": "BIGINT", "DATE": "DATE"}
            fields = [n + " " + types.get(typ, typ) + " NOT NULL" for n, typ, *_ in cols]
            parts = self.ranges(bounds)
            ddl = (
                f"CREATE TABLE {t} ("
                + ",".join(fields)
                + f", PRIMARY KEY ({pk})) PARTITION BY RANGE({k}) ({parts})"
            )
            info[t] = dict(ddl=ddl, check=agg, expected=test, bounds=bounds)
            print(t, test, flush=True)
        self.save("schema.json", info)
        self.save(
            "settings.json",
            dict(
                sf="1",
                duckdb=duckdb.__version__,
                platform=d.sql("pragma platform").fetchone(),
                created=datetime.datetime.now(datetime.timezone.utc),
            ),
        )
        qs = d.sql("select query_nr,query from tpch_queries() order by query_nr").fetchall()
        if [n for n, q in qs] != list(range(1, 23)) or sum(
            t["expected"][0] for t in info.values()
        ) != 8661245:
            raise ValueError("unexpected TPC-H reference")
        for n, q in qs:
            rel = d.sql(q)
            result = dict(sql=q, types=[str(t) for t in rel.types], rows=rel.fetchall())
            self.save("q%02d.json" % n, result)
            print("oracle", n, len(result["rows"]), flush=True)
        d.close()

    @staticmethod
    def value(v):
        if isinstance(v, (str, datetime.date)):
            return "'" + str(v).replace("'", "''") + "'"
        if v is None:
            return "NULL"
        return str(v)

    def insert_chunk(self, client, sql):
        return checked(client, sql)

    def existing_summary(self, client, sql):
        raise ValueError("resume requires an idempotent loader")

    def load(self, *, resume=False):
        import duckdb

        if self.read("settings.json")["sf"] != "1":
            raise ValueError("expected SF1")
        d = duckdb.connect(str(self.db), read_only=True)
        c = self.connect()
        tables = self.schema()
        self.save("loaded-schema.json", tables)
        start = time.monotonic()
        for name, m in tables.items():
            if not resume:
                checked(c, m["ddl"])
            place = checked(c, "SHOW PARTITIONS FROM " + name)["rows"]
            self.line("placement.jsonl", dict(table=name, rows=place))
            if (
                len(place) != len(m["bounds"]) + 1
                or len({p[2] for p in place}) != min(len(place), len(self.streams))
                or not {p[2] for p in place}.issubset(self.streams)
                or not all(p[3] == "Active" for p in place)
            ):
                raise AssertionError(place)

        def insert(chunks):
            client = self.connect()
            ack = 0
            for t, rows in chunks:
                q = (
                    "INSERT INTO "
                    + t
                    + " VALUES "
                    + ",".join("(" + ",".join(map(self.value, r)) + ")" for r in rows)
                )
                r = self.insert_chunk(client, q)
                if r["affected"] != len(rows):
                    raise AssertionError(r)
                ack += len(rows)
            client.close()
            return ack

        for name, pk in keys.items():
            if resume:
                # Only the preparation harness supports this path. It uses
                # deterministic chunks, the same generation and the original
                # request key for every retry. Recheck every range afterwards.
                meta = tables[name]
                current = self.existing_summary(c, meta["check"])
                print("resume", name, current, flush=True)
                if [None if x is None else Decimal(str(x)) for x in current] == meta["expected"]:
                    continue
            t = time.monotonic()
            count = 0
            cur = d.execute("select * from " + name + " order by " + pk)
            with concurrent.futures.ThreadPoolExecutor(max_workers=self.workers) as pool:
                while True:
                    tasks = [[] for _ in range(self.workers)]
                    for i in range(8 * self.workers):
                        rows = cur.fetchmany(self.chunk)
                        if not rows:
                            break
                        tasks[i % self.workers].append((name, rows))
                    if not tasks[0]:
                        break
                    count += sum(pool.map(insert, tasks))
                    if count % 128000 == 0:
                        print("progress", name, count, round(time.monotonic() - t, 1), flush=True)
            if count != tables[name]["expected"][0]:
                raise AssertionError((name, count))
            self.line("load.jsonl", dict(table=name, ack=count, seconds=time.monotonic() - t))
            print("loaded", name, count, round(time.monotonic() - t, 2), flush=True)
        print("ingestion seconds", round(time.monotonic() - start, 2), flush=True)
        d.close()
        c.close()

    def verify(self, phase):
        c = self.connect()
        data = {}
        for name, m in self.read("schema.json").items():
            r = query(c, m["check"])
            if "error" in r:
                k = keys[name].split(",")[0]
                expected = m["expected"]
                parts = []
                for lo in range(expected[1], expected[2] + 1, 30000):
                    s = checked(c, m["check"] + f" WHERE {k} BETWEEN {lo} AND {lo+29999}")["rows"][0]
                    if int(s[0]):
                        parts.append([int(Decimal(str(z))) for z in s])
                actual = [
                    sum(p[0] for p in parts),
                    min(p[1] for p in parts),
                    max(p[2] for p in parts),
                    sum(p[3] for p in parts),
                ]
                data[name] = dict(full=r, by_range=actual, parts=parts, ok=actual == expected)
            else:
                data[name] = dict(
                    full=r, ok=([[Decimal(str(v)) for v in row] for row in r["rows"]] == [m["expected"]])
                )
        self.save(phase + ".json", data)
        print(phase, {k: r["ok"] for k, r in data.items()}, flush=True)
        c.close()
        return all(r["ok"] for r in data.values())

    def run(self, snapshot=None, repeats=3, *, start_queries=None):
        if self.read("settings.json")["sf"] != "1":
            raise ValueError("expected SF1")
        if not self.verify("before"):
            raise RuntimeError("check input data before measuring")
        client = self.connect()
        if (self.out / "runs.jsonl").exists():
            raise FileExistsError("runs.jsonl")
        if snapshot:
            snapshot("q-start")
        if repeats < 1:
            raise ValueError('repeats must be positive')
        if start_queries:
            start_queries()
        for rep in range(1, repeats + 1):
            for n in range(1, 23):
                q = self.read("q%02d.json" % n)
                sent = time.monotonic()
                r = query(client, q["sql"])
                finished = time.monotonic()
                msg = r.get("error") or compare(q, r["rows"])
                tag = "error" if "error" in r else "mismatch" if msg else "ok"
                item = dict(
                    n=n,
                    rep=rep,
                    sent=sent, finished=finished, status=tag,
                    detail=msg,
                    ms=round(r["ms"], 4),
                    rows=len(r.get("rows", [])),
                    expected=len(q["rows"]),
                )
                if snapshot:
                    snapshot(f"q-{rep}-{n:02}")
                self.line("runs.jsonl", item)
                self.save("result-%d-%02d.json" % (rep, n), r)
                print(rep, n, tag, item["ms"], msg[:130], flush=True)
        client.close()
        if not self.verify("after"):
            raise RuntimeError("input changed")
        failures = [
            r
            for r in map(json.loads, (self.out / "runs.jsonl").read_text().splitlines())
            if r["status"] != "ok"
        ]
        if failures:
            raise AssertionError(failures)
