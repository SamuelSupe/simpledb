"""PEP 249 (DB-API 2.0) compliant synchronous driver for SimpleDB over HTTP/2 & mTLS."""
from __future__ import annotations

import datetime
from decimal import Decimal
import http.client
import socket
import urllib.error
from typing import Any, Iterable, Iterator, List, Optional, Sequence, Tuple

from .client import (
    QueryResult,
    SimpleDbClient,
    SimpleDbError,
    SimpleDbTransaction,
    Statement,
    _FIRST_IDENT_RE,
    _SQL_DELIMITERS,
    _looks_like_write,
    _strip_leading_sql_noise,
)

_TRANSPORT_ERRORS = (urllib.error.URLError, TimeoutError, socket.timeout, http.client.HTTPException, OSError)

apilevel = "2.0"
threadsafety = 1
paramstyle = "format"
Binary = bytes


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
        exc: DatabaseError = IntegrityError(str(err))
    elif state.startswith("42"):
        exc = ProgrammingError(str(err))
    elif state.startswith("22"):
        exc = DataError(str(err))
    elif state.startswith("0A"):
        exc = NotSupportedError(str(err))
    else:
        exc = OperationalError(str(err))
    exc.errno = err.code  # type: ignore[attr-defined]
    exc.sqlstate = err.sql_state  # type: ignore[attr-defined]
    exc.statement_index = err.statement_index  # type: ignore[attr-defined]
    return exc


def _map_transport_error(err: Exception) -> OperationalError:
    exc = OperationalError(str(err))
    exc.errno = 2013  # type: ignore[attr-defined]
    exc.sqlstate = "08S01"  # type: ignore[attr-defined]
    return exc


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
        if ch == "#" or (ch == "-" and i + 1 < n and sql[i + 1] == "-" and (i + 2 == n or ord(sql[i + 2]) <= 32)):
            end = sql.find("\n", i + (1 if ch == "#" else 2))
            if end == -1:
                out.append(sql[i:])
                break
            out.append(sql[i : end + 1])
            i = end + 1
            continue
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            if i + 2 < n and sql[i + 2] == "!":
                j = i + 3
                while j < n and j < i + 9 and sql[j].isdigit():
                    j += 1
                out.append(sql[i:j])
                i = j
                continue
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


_RESULT_DECODERS = {
    "BLOB": bytes.fromhex,
    "DECIMAL": Decimal,
    "DATE": datetime.date.fromisoformat,
    "DATETIME": datetime.datetime.fromisoformat,
    "TIMESTAMP": datetime.datetime.fromisoformat,
}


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
        self._pending: Iterator[QueryResult] = iter(())

    def _reset_results(self) -> None:
        self._pending = iter(())
        self._rows = []
        self._pos = 0
        self.description = None
        self.rowcount = -1
        self.lastrowid = None

    def _ensure_open(self) -> None:
        if self._closed or self._conn._closed:
            raise InterfaceError("cursor or connection is closed")

    def execute(self, operation: str, parameters: Optional[Sequence[Any]] = None) -> "Cursor":
        self._ensure_open()
        self._reset_results()
        sql = convert_format_placeholders(operation, unescape_quoted_percent=True) if parameters is not None else operation
        params = list(parameters) if parameters is not None else []
        try:
            res = self._conn._execute_raw(sql, params)
        except SimpleDbError as e:
            raise _map_error(e) from e
        except _TRANSPORT_ERRORS as e:
            raise _map_transport_error(e) from e

        self._pending = iter(res.results)
        self._select_result(next(self._pending, res))
        return self

    def nextset(self) -> Optional[bool]:
        """Discard unread rows and advance to the next statement result."""
        self._ensure_open()
        result = next(self._pending, None)
        if result is None:
            return None
        self._select_result(result)
        return True

    def _select_result(self, res: QueryResult) -> None:
        if res.columns:
            self.description = [
                (c.get("name"), c.get("type") or c.get("data_type"), None, None, None, None, True)
                for c in res.columns
            ]
            decoders = [_RESULT_DECODERS.get((c[1] or "").partition("(")[0].upper()) for c in self.description]
            self._rows = [
                tuple(decode(value) if decode and isinstance(value, str) else value
                      for decode, value in zip(decoders, row))
                for row in res.rows
            ]
            self.rowcount = len(self._rows)
        else:
            self.description = None
            self._rows = []
            self.rowcount = int(res.rows_affected)
        self.lastrowid = res.last_insert_id
        self._pos = 0

    def executemany(self, operation: str, seq_of_parameters: Iterable[Sequence[Any]]) -> "Cursor":
        self._ensure_open()
        self._reset_results()
        sql = convert_format_placeholders(operation, unescape_quoted_percent=True)
        param_lists = [list(p) for p in seq_of_parameters]
        if not param_lists:
            self.rowcount = 0
            return self
        total = 0
        try:
            if self._conn._tx is None and self._conn.autocommit:
                is_write = _looks_like_write(sql)
                if self._conn.read_only and is_write:
                    raise OperationalError("connection is read-only")
                batch_limit = 1000
                for start in range(0, len(param_lists), batch_limit):
                    chunk = [Statement(sql, p) for p in param_lists[start : start + batch_limit]]
                    if is_write:
                        out = self._conn._client.tx_batch(chunk)
                        results = out.results
                    else:
                        out = self._conn._client.query_batch(chunk)
                        results = out.results
                    total += sum(int(r.rows_affected) for r in results)
                    if results:
                        self.lastrowid = results[-1].last_insert_id
            else:
                for p in param_lists:
                    res = self._conn._execute_raw(sql, p)
                    total += int(res.rows_affected)
                    self.lastrowid = res.last_insert_id
        except SimpleDbError as e:
            raise _map_error(e) from e
        except _TRANSPORT_ERRORS as e:
            raise _map_transport_error(e) from e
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
        self._reset_results()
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


_NON_TX_KEYWORDS = frozenset({"CREATE", "DROP", "ALTER", "TRUNCATE", "RENAME", "ANALYZE", "LOCK", "UNLOCK"})


def _statement_requires_non_tx(sql: str) -> bool:
    trimmed = _strip_leading_sql_noise(sql)
    if not trimmed:
        return False
    m = _FIRST_IDENT_RE.match(trimmed)
    return bool(m and m.group(0).upper() in _NON_TX_KEYWORDS)


def _requires_non_tx(sql: str) -> bool:
    start = 0
    if ";" in sql:
        for token in _SQL_DELIMITERS.finditer(sql):
            if token.group() == ";":
                if _statement_requires_non_tx(sql[start : token.start()]):
                    return True
                start = token.end()
    return _statement_requires_non_tx(sql[start:])


class Connection:
    def __init__(
        self,
        url: str,
        *,
        tenant: str = "default",
        database: str = "default",
        api_key: Optional[str] = None,
        autocommit: bool = False,
        sql_session: bool = False,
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
        self.isolation_level = "REPEATABLE READ"
        if sql_session:
            try:
                self._client.open_sql_session()
            except SimpleDbError as e:
                raise _map_error(e) from e
            except _TRANSPORT_ERRORS as e:
                raise _map_transport_error(e) from e
        self._autocommit = autocommit
        self.read_only = read_only
        self._tx: Optional[SimpleDbTransaction] = None
        self._closed = False

    @property
    def autocommit(self) -> bool:
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        flag = bool(value)
        if flag and self._tx is not None and not self._closed:
            self.commit()
        self._autocommit = flag

    def _execute_raw(self, sql: str, params: List[Any]) -> Any:
        if self.read_only and _looks_like_write(sql):
            raise OperationalError("connection is read-only")
        non_tx = _requires_non_tx(sql)
        if self._autocommit or non_tx:
            if self._tx is not None and non_tx:
                self.commit()
            res = self._client.query(sql, params)
        else:
            if self._tx is None:
                self._tx = self._client.begin_tx(read_only=self.read_only, isolation=self.isolation_level.lower().replace(" ", "_"))
            try:
                res = self._tx.query(sql, params)
            except SimpleDbError as err:
                if err.http_status == 404 and (err.code == 1305 or err.sql_state == "25000") and self._tx is not None:
                    self._tx._finished = True
                    self._tx = None
                raise
        new_db = getattr(res, "new_database", None) or next(
            (r.new_database for r in reversed(getattr(res, "results", ()) or ()) if getattr(r, "new_database", None)),
            None,
        )
        if new_db:
            self._client.database = new_db
        return res

    def cursor(self) -> Cursor:
        if self._closed:
            raise InterfaceError("connection is closed")
        return Cursor(self)

    def ping(self, reconnect: bool = False) -> None:
        if self._closed:
            raise InterfaceError("connection is closed")
        try:
            if self._client.sql_session_id is None:
                self._client.health()
            else:
                self._client.query("SELECT 1")
        except SimpleDbError as e:
            raise _map_error(e) from e
        except _TRANSPORT_ERRORS as e:
            raise _map_transport_error(e) from e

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
            except _TRANSPORT_ERRORS as e:
                if not getattr(tx, "_finished", True):
                    try:
                        tx.rollback()
                    except Exception:
                        pass
                raise _map_transport_error(e) from e

    def rollback(self) -> None:
        if self._closed:
            raise InterfaceError("connection is closed")
        if self._tx is not None:
            tx = self._tx
            self._tx = None
            try:
                tx.rollback()
            except SimpleDbError as e:
                if e.http_status == 404:
                    return
                raise _map_error(e) from e
            except _TRANSPORT_ERRORS as e:
                raise _map_transport_error(e) from e

    def close(self) -> None:
        if not self._closed:
            if self._tx is not None:
                try:
                    self._tx.rollback()
                except Exception:
                    pass
                self._tx = None
            self._closed = True
            try:
                self._client.close_sql_session()
            except SimpleDbError as e:
                raise _map_error(e) from e
            except _TRANSPORT_ERRORS as e:
                raise _map_transport_error(e) from e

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
    sql_session: bool = False,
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
        sql_session=sql_session,
        read_only=read_only,
        ca_cert=ca_cert,
        client_cert=client_cert,
        client_key=client_key,
    )
