"""PEP 249 (DB-API 2.0) compliant synchronous driver for SimpleDB over HTTP/2 & mTLS."""
from __future__ import annotations

from typing import Any, Iterable, List, Optional, Sequence, Tuple

from .client import SimpleDbClient, SimpleDbError, SimpleDbTransaction, Statement, _strip_leading_sql_noise

apilevel = "2.0"
threadsafety = 1
paramstyle = "format"


class Warning(Exception):
    pass


class Error(Exception):
    pass


class InterfaceError(Error):
    pass


class DatabaseError(Error):
    pass


class DataError(DatabaseError):
    pass


class OperationalError(DatabaseError):
    pass


class IntegrityError(DatabaseError):
    pass


class InternalError(DatabaseError):
    pass


class ProgrammingError(DatabaseError):
    pass


class NotSupportedError(DatabaseError):
    pass


def _map_error(err: SimpleDbError) -> DatabaseError:
    state = (err.sql_state or "").upper()
    if state.startswith("23"):
        return IntegrityError(str(err))
    if state.startswith("42"):
        return ProgrammingError(str(err))
    if state.startswith("22"):
        return DataError(str(err))
    if state.startswith("0A"):
        return NotSupportedError(str(err))
    return OperationalError(str(err))


def convert_format_placeholders(sql: str, unescape_quoted_percent: bool = False) -> str:
    """Converts DB-API `%s` (and `%%` -> `%`) placeholders into `?`.

    When `unescape_quoted_percent=True` (used whenever `parameters` are provided),
    escaped `%%` sequences inside `'...'` and `"..."` string literals are also
    collapsed to `%` per PEP 249 `paramstyle="format"` semantics (e.g. `LIKE '%%foo%%'`).
    """
    out: List[str] = []
    i = 0
    n = len(sql)
    in_quote: Optional[str] = None
    while i < n:
        ch = sql[i]
        if in_quote is not None:
            if unescape_quoted_percent and in_quote != "`" and ch == "%" and i + 1 < n and sql[i + 1] == "%":
                out.append("%")
                i += 2
                continue
            out.append(ch)
            if ch == "\\" and in_quote != "`" and i + 1 < n:
                out.append(sql[i + 1])
                i += 2
                continue
            if ch == in_quote:
                if i + 1 < n and sql[i + 1] == in_quote:
                    out.append(sql[i + 1])
                    i += 2
                    continue
                in_quote = None
            i += 1
            continue
        if ch == "#" or (ch == "-" and i + 1 < n and sql[i + 1] == "-"):
            end = sql.find("\n", i + (1 if ch == "#" else 2))
            if end == -1:
                out.append(sql[i:])
                break
            out.append(sql[i : end + 1])
            i = end + 1
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            end = sql.find("*/", i + 2)
            if end == -1:
                out.append(sql[i:])
                break
            out.append(sql[i : end + 2])
            i = end + 2
            continue
        if ch in ("'", '"', "`"):
            in_quote = ch
            out.append(ch)
            i += 1
            continue
        if ch == "%" and i + 1 < n:
            nxt = sql[i + 1]
            if nxt == "s":
                out.append("?")
                i += 2
                continue
            if nxt == "%":
                out.append("%")
                i += 2
                continue
        out.append(ch)
        i += 1
    return "".join(out)


class Cursor:
    def __init__(self, conn: "Connection") -> None:
        self._conn = conn
        self._closed = False
        self.arraysize: int = 1
        self.description: Optional[List[Tuple[Any, ...]]] = None
        self.rowcount: int = -1
        self.lastrowid: Optional[int] = None
        self._rows: List[Tuple[Any, ...]] = []
        self._pos: int = 0

    def _ensure_open(self) -> None:
        if self._closed or self._conn._closed:
            raise InterfaceError("cursor or connection is closed")

    def execute(self, operation: str, parameters: Optional[Sequence[Any]] = None) -> "Cursor":
        self._ensure_open()
        sql = convert_format_placeholders(operation, unescape_quoted_percent=(parameters is not None))
        params = list(parameters) if parameters is not None else []
        try:
            res = self._conn._execute_raw(sql, params)
        except SimpleDbError as e:
            raise _map_error(e) from e

        if res.columns:
            self.description = [
                (c.get("name"), c.get("type") or c.get("data_type"), None, None, None, None, True)
                for c in res.columns
            ]
            self._rows = [tuple(r) for r in res.rows]
            self.rowcount = len(self._rows)
        else:
            self.description = None
            self._rows = []
            self.rowcount = int(res.rows_affected)
        self.lastrowid = res.last_insert_id
        self._pos = 0
        return self

    def executemany(self, operation: str, seq_of_parameters: Iterable[Sequence[Any]]) -> "Cursor":
        self._ensure_open()
        sql = convert_format_placeholders(operation, unescape_quoted_percent=True)
        param_lists = [list(p) for p in seq_of_parameters]
        if not param_lists:
            self.rowcount = 0
            return self
        total = 0
        try:
            if self._conn._tx is None and self._conn.autocommit:
                stmts = [Statement(sql, p) for p in param_lists]
                out = self._conn._client.tx_batch(stmts)
                total = sum(int(r.rows_affected) for r in out.results)
                if out.results:
                    self.lastrowid = out.results[-1].last_insert_id
            else:
                for p in param_lists:
                    res = self._conn._execute_raw(sql, p)
                    total += int(res.rows_affected)
                    self.lastrowid = res.last_insert_id
        except SimpleDbError as e:
            raise _map_error(e) from e
        self.description = None
        self._rows = []
        self._pos = 0
        self.rowcount = total
        return self

    def fetchone(self) -> Optional[Tuple[Any, ...]]:
        self._ensure_open()
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchmany(self, size: Optional[int] = None) -> List[Tuple[Any, ...]]:
        self._ensure_open()
        n = self.arraysize if size is None else size
        if n <= 0:
            return []
        chunk = self._rows[self._pos : self._pos + n]
        self._pos += len(chunk)
        return chunk

    def fetchall(self) -> List[Tuple[Any, ...]]:
        self._ensure_open()
        rest = self._rows[self._pos :]
        self._pos = len(self._rows)
        return rest

    def close(self) -> None:
        self._closed = True

    def setinputsizes(self, sizes: Any) -> None:
        pass

    def setoutputsize(self, size: Any, column: Any = None) -> None:
        pass

    def __iter__(self) -> "Cursor":
        return self

    def __next__(self) -> Tuple[Any, ...]:
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def __enter__(self) -> "Cursor":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


class Connection:
    def __init__(
        self,
        url: str,
        *,
        tenant: str = "default",
        database: str = "default",
        api_key: Optional[str] = None,
        autocommit: bool = False,
        read_only: bool = False,
        ca_cert: Optional[str] = None,
        client_cert: Optional[str] = None,
        client_key: Optional[str] = None,
    ) -> None:
        self._client = SimpleDbClient(
            url=url,
            tenant=tenant,
            database=database,
            api_key=api_key,
            tls_ca_file=ca_cert,
            tls_client_cert=client_cert,
            tls_client_key=client_key,
        )
        self.autocommit = autocommit
        self.read_only = read_only
        self._tx: Optional[SimpleDbTransaction] = None
        self._closed = False

    def _execute_raw(self, sql: str, params: List[Any]) -> Any:
        stripped = _strip_leading_sql_noise(sql)
        first = stripped.split(None, 1)[0].upper() if stripped else ""
        if self.autocommit or first in ("CREATE", "DROP", "ALTER", "TRUNCATE"):
            if self._tx is not None and first in ("CREATE", "DROP", "ALTER", "TRUNCATE"):
                self.commit()
            return self._client.query(sql, params)
        if self._tx is None:
            self._tx = self._client.begin_tx(read_only=self.read_only)
        return self._tx.query(sql, params)

    def cursor(self) -> Cursor:
        if self._closed:
            raise InterfaceError("connection is closed")
        return Cursor(self)

    def commit(self) -> None:
        if self._closed:
            raise InterfaceError("connection is closed")
        if self._tx is not None:
            tx = self._tx
            self._tx = None
            try:
                tx.commit()
            except SimpleDbError as e:
                if not getattr(tx, "_finished", True):
                    try:
                        tx.rollback()
                    except Exception:
                        pass
                raise _map_error(e) from e

    def rollback(self) -> None:
        if self._closed:
            raise InterfaceError("connection is closed")
        if self._tx is not None:
            tx = self._tx
            self._tx = None
            try:
                tx.rollback()
            except SimpleDbError as e:
                raise _map_error(e) from e

    def close(self) -> None:
        if not self._closed:
            if self._tx is not None:
                try:
                    self._tx.rollback()
                except Exception:
                    pass
                self._tx = None
            self._closed = True

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        try:
            if exc_type is not None:
                self.rollback()
            else:
                self.commit()
        finally:
            self.close()


def connect(
    url: str,
    *,
    tenant: str = "default",
    database: str = "default",
    api_key: Optional[str] = None,
    autocommit: bool = False,
    read_only: bool = False,
    ca_cert: Optional[str] = None,
    client_cert: Optional[str] = None,
    client_key: Optional[str] = None,
) -> Connection:
    return Connection(
        url,
        tenant=tenant,
        database=database,
        api_key=api_key,
        autocommit=autocommit,
        read_only=read_only,
        ca_cert=ca_cert,
        client_cert=client_cert,
        client_key=client_key,
    )
