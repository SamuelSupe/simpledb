from __future__ import annotations

import datetime
from decimal import Decimal
import http.client
import json
import math
import re
import socket
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, TypeVar

T = TypeVar("T")


class SimpleDbError(Exception):
    """Structured error returned by SimpleDB HTTP endpoints."""

    def __init__(
        self,
        http_status: int,
        code: int,
        sql_state: str,
        message: str,
        retryable: bool = False,
        statement_index: Optional[int] = None,
    ) -> None:
        super().__init__(
            f"SimpleDB error (HTTP {http_status}, code={code}, sql_state={sql_state}): {message}"
        )
        self.http_status = http_status
        self.code = code
        self.sql_state = sql_state
        self.message = message
        self.retryable = retryable
        self.statement_index = statement_index


@dataclass(frozen=True)
class RetryPolicy:
    max_retries: int = 3
    base_backoff_secs: float = 0.025
    max_backoff_secs: float = 1.0

    def delay_for(self, attempt: int, retry_after: Optional[str] = None) -> float:
        if retry_after:
            try:
                secs = float(retry_after)
                if secs > 0:
                    return min(secs, self.max_backoff_secs)
            except ValueError:
                pass
        return min(self.base_backoff_secs * (2 ** min(attempt, 10)), self.max_backoff_secs)


@dataclass(frozen=True)
class Statement:
    sql: str
    params: Sequence[Any] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {"sql": self.sql, "params": _encode_params(self.params)}


@dataclass
class QueryResult:
    columns: List[Dict[str, Any]]
    rows: List[List[Any]]
    rows_affected: int
    last_insert_id: Optional[int]
    lsn: int
    node_role: str
    execution_ms: float
    new_database: Optional[str] = None
    results: List[QueryResult] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "QueryResult":
        return cls(
            columns=data.get("columns", []),
            rows=data.get("rows", []),
            rows_affected=int(data.get("rows_affected", 0)),
            last_insert_id=data.get("last_insert_id"),
            lsn=int(data.get("lsn", 0)),
            node_role=str(data.get("node_role", "primary")),
            execution_ms=float(data.get("execution_ms", 0.0)),
            new_database=data.get("new_database"),
            results=[cls.from_dict(r) for r in data.get("results", [])],
        )


@dataclass
class QueryBatchResult:
    results: List[QueryResult]
    lsn: int
    node_role: str
    duration_ms: float


@dataclass
class BatchTxResult:
    results: List[QueryResult]
    commit_lsn: int
    duration_ms: float


class QueryStream:
    """Lazy iterable NDJSON stream returned by `/v1/query/stream`."""

    def __init__(self, header: Dict[str, Any], rows: Iterator[List[Any]], closer: Optional[Callable[[], None]] = None) -> None:
        self.header = header
        self.columns: List[Dict[str, Any]] = header.get("columns", [])
        self.lsn: int = int(header.get("lsn", 0))
        self.node_role: str = str(header.get("node_role", "primary"))
        self.rows_affected: int = int(header.get("rows_affected", 0))
        self._rows = rows
        self._closer = closer

    def close(self) -> None:
        if self._closer is not None:
            fn = self._closer
            self._closer = None
            fn()

    def __enter__(self) -> "QueryStream":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def __iter__(self) -> Iterator[List[Any]]:
        try:
            for row in self._rows:
                yield row
        finally:
            self.close()


_SAVEPOINT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")


_FIRST_IDENT_RE = re.compile(r"^[A-Za-z0-9_]+")


def _strip_leading_sql_noise(sql: str) -> str:
    s = sql
    while True:
        s = s.lstrip()
        if s.startswith("--") and (len(s) == 2 or ord(s[2]) <= 32):
            nl = s.find("\n")
            s = "" if nl == -1 else s[nl + 1 :]
        elif s.startswith("#"):
            nl = s.find("\n")
            s = "" if nl == -1 else s[nl + 1 :]
        elif s.startswith("/*!"):
            i = 3
            while i < len(s) and i < 9 and s[i].isdigit():
                i += 1
            s = s[i:]
        elif s.startswith("/*"):
            end = s.find("*/", 2)
            s = "" if end == -1 else s[end + 2 :]
        elif s.startswith("*/"):
            s = s[2:]
        elif s.startswith("("):
            s = s[1:]
        else:
            return s


_SQL_DELIMITERS = re.compile(
    r"""'(?:\\.|''|[^'\\])*'|"(?:\\.|""|[^"\\])*"|`(?:``|[^`])*`|/\*(?!!).*?\*/|(?:\#|--(?=\s|$))[^\n]*|;""",
    re.DOTALL,
)


def _looks_like_write(sql: str) -> bool:
    # A leading SELECT does not make the whole request safe on a read-only connection.
    start = 0
    if ";" in sql:
        for token in _SQL_DELIMITERS.finditer(sql):
            if token.group() == ";":
                if _statement_looks_like_write(sql[start:token.start()]):
                    return True
                start = token.end()
    return _statement_looks_like_write(sql[start:])


def _statement_looks_like_write(sql: str) -> bool:
    trimmed = _strip_leading_sql_noise(sql)
    if not trimmed:
        return False
    m = _FIRST_IDENT_RE.match(trimmed)
    first = m.group(0).upper() if m else ""
    if first in ("SELECT", "SHOW", "DESCRIBE", "DESC", "EXPLAIN"):
        upper = " ".join(trimmed.split()).upper()
        return "FOR UPDATE" in upper or "FOR SHARE" in upper or "LOCK IN SHARE MODE" in upper
    if first == "WITH":
        upper = " ".join(trimmed.split()).upper()
        return any(k in upper for k in ("INSERT", "UPDATE", "DELETE", "REPLACE", "FOR UPDATE", "FOR SHARE", "LOCK IN SHARE MODE"))
    return True


def _json_default(obj: Any) -> Any:
    if isinstance(obj, (bytes, bytearray, memoryview)):
        return {"$smdb_hex": bytes(obj).hex()}
    if isinstance(obj, Decimal):
        if not obj.is_finite():
            raise ValueError(f"Non-finite Decimal ({obj}) is not a valid SimpleDB parameter")
        return {"$smdb_decimal": str(obj)}
    if isinstance(obj, datetime.datetime):
        return {"$smdb_timestamp": obj.isoformat(sep=" ")}
    if isinstance(obj, datetime.date):
        return {"$smdb_date": obj.isoformat()}
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def _json_default_nested(obj: Any) -> Any:
    if isinstance(obj, (bytes, bytearray, memoryview)):
        return bytes(obj).hex()
    if isinstance(obj, Decimal):
        if not obj.is_finite():
            raise ValueError(f"Non-finite Decimal ({obj}) is not valid JSON")
        return str(obj)
    if isinstance(obj, datetime.datetime):
        return obj.isoformat(sep=" ")
    if isinstance(obj, datetime.date):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


_I64_MIN = -(1 << 63)
_I64_MAX = (1 << 63) - 1


def _encode_nested_json(obj: Any) -> Any:
    if isinstance(obj, float) and not math.isfinite(obj):
        raise ValueError(f"Non-finite float ({obj}) is not valid JSON")
    if isinstance(obj, dict):
        return {k: _encode_nested_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_encode_nested_json(v) for v in obj]
    if isinstance(obj, (bytes, bytearray, memoryview, Decimal, datetime.datetime, datetime.date)):
        return _json_default_nested(obj)
    return obj


def _encode_param(obj: Any) -> Any:
    if isinstance(obj, float) and not math.isfinite(obj):
        raise ValueError(f"Non-finite float ({obj}) is not a valid SimpleDB parameter")
    if not isinstance(obj, bool) and isinstance(obj, int) and (obj < _I64_MIN or obj > _I64_MAX):
        return {"$smdb_decimal": str(obj)}
    if isinstance(obj, (bytes, bytearray, memoryview, Decimal, datetime.datetime, datetime.date)):
        return _json_default(obj)
    if isinstance(obj, dict):
        encoded = _encode_nested_json(obj)
        if len(encoded) == 1:
            only_key = next(iter(encoded))
            if isinstance(only_key, str) and only_key.startswith("$smdb_"):
                return {"$smdb_json": encoded}
        return encoded
    if isinstance(obj, (list, tuple)):
        return _encode_nested_json(obj)
    return obj


def _encode_params(params: Optional[Sequence[Any]]) -> List[Any]:
    return [_encode_param(p) for p in (params or [])]


def _parse_server_error(status: int, raw: bytes) -> SimpleDbError:
    text = raw.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(text)
        err = parsed.get("error") if isinstance(parsed, dict) else None
        if isinstance(err, dict):
            return SimpleDbError(
                http_status=status,
                code=int(err.get("code", 1105)),
                sql_state=str(err.get("sql_state", "HY000")),
                message=str(err.get("message", text)),
                retryable=bool(err.get("retryable", False)),
                statement_index=err.get("statement_index"),
            )
    except ValueError:
        pass
    return SimpleDbError(
        http_status=status,
        code=1105,
        sql_state="HY000",
        message=text or f"HTTP {status}",
        retryable=status in (429, 502, 503, 504),
    )


class SimpleDbTransaction:
    """Interactive transaction supporting `with client.transaction() as tx:` context manager."""

    def __init__(
        self,
        client: "SimpleDbClient",
        tx_id: str,
        read_lsn: int,
        expires_in_secs: int,
        durability: Optional[str] = None,
    ) -> None:
        self._client = client
        self.tx_id = tx_id
        self.read_lsn = read_lsn
        self.expires_in_secs = expires_in_secs
        self._durability = durability
        self._finished = False

    def __enter__(self) -> "SimpleDbTransaction":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._finished:
            return
        if exc_type is None:
            try:
                self.commit()
            except Exception:
                if not self._finished:
                    try:
                        self.rollback()
                    except Exception:
                        pass
                raise
        else:
            try:
                self.rollback()
            except Exception:
                pass

    def query(self, sql: str, params: Optional[Sequence[Any]] = None) -> QueryResult:
        if self._finished:
            raise RuntimeError("Transaction is already finished")
        extra: Dict[str, str] = {
            "x-tx-id": self.tx_id,
            "x-db-read-preference": "primary",
        }
        if self._durability:
            extra["x-db-durability"] = self._durability.lower()
        data = self._client._request_json(
            "POST",
            "/v1/query",
            extra,
            {"sql": sql, "params": _encode_params(params), "tx_id": self.tx_id},
            allow_retry=False,
        )
        return QueryResult.from_dict(data)

    def savepoint(self, name: str) -> None:
        if not _SAVEPOINT_RE.match(name):
            raise ValueError(f"Invalid savepoint identifier: {name!r}")
        self.query(f"SAVEPOINT {name}")

    def release_savepoint(self, name: str) -> None:
        if not _SAVEPOINT_RE.match(name):
            raise ValueError(f"Invalid savepoint identifier: {name!r}")
        self.query(f"RELEASE SAVEPOINT {name}")

    def rollback_to_savepoint(self, name: str) -> None:
        if not _SAVEPOINT_RE.match(name):
            raise ValueError(f"Invalid savepoint identifier: {name!r}")
        self.query(f"ROLLBACK TO SAVEPOINT {name}")

    def commit(self) -> int:
        if self._finished:
            raise RuntimeError("Transaction is already finished")
        extra: Dict[str, str] = {
            "x-tx-id": self.tx_id,
            "x-db-read-preference": "primary",
            "idempotency-key": str(uuid.uuid4()),
        }
        body: Dict[str, Any] = {"tx_id": self.tx_id}
        if self._durability:
            extra["x-db-durability"] = self._durability.lower()
            body["durability"] = self._durability
        max_attempts = self._client.retry.max_retries + 1
        prior_transport_err: Optional[Exception] = None
        for attempt in range(max_attempts):
            try:
                if attempt:
                    self._client._verify_retry(extra["idempotency-key"])
                data = self._client._request_json("POST", "/v1/tx/commit", extra, body, allow_retry=False)
                self._finished = True
                commit_lsn = int(data["commit_lsn"])
                return commit_lsn
            except GenerationMismatch:
                self._finished = True
                raise
            except SimpleDbError as err:
                if err.http_status == 429 and attempt + 1 < max_attempts:
                    time.sleep(self._client.retry.delay_for(attempt))
                    continue
                if err.http_status in (502, 503, 504) and attempt + 1 < max_attempts:
                    prior_transport_err = err
                    time.sleep(self._client.retry.delay_for(attempt))
                    continue
                if prior_transport_err is not None:
                    self._finished = True
                    if isinstance(prior_transport_err, SimpleDbError):
                        raise prior_transport_err from None
                    raise SimpleDbError(503, 1205, "HY000", str(prior_transport_err), retryable=True) from None
                if err.http_status in (404, 502, 503, 504):
                    self._finished = True
                raise
            except (urllib.error.URLError, TimeoutError, socket.timeout, http.client.HTTPException, OSError) as exc:
                prior_transport_err = exc
                if attempt + 1 < max_attempts:
                    time.sleep(self._client.retry.delay_for(attempt))
                    continue
                self._finished = True
                raise
        raise RuntimeError("Transaction commit retries exhausted")

    def rollback(self) -> None:
        if self._finished:
            return
        self._finished = True
        self._client._request_json(
            "POST",
            "/v1/tx/rollback",
            {"x-tx-id": self.tx_id, "x-db-read-preference": "primary"},
            {"tx_id": self.tx_id},
            allow_retry=False,
        )


@dataclass(frozen=True)
class ClusterIdentity:
    cluster_uuid: str
    generation: int

    def __post_init__(self):
        identifier = uuid.UUID(self.cluster_uuid)
        if (not identifier.int or str(identifier) != self.cluster_uuid or
                type(self.generation) is not int or not 0 < self.generation < 2**64):
            raise ValueError("Invalid cluster identity")

    def headers(self):
        return {"x-db-cluster-uuid": self.cluster_uuid, "x-db-generation": str(self.generation)}


class GenerationMismatch(SimpleDbError):
    def __init__(self, identity, key):
        super().__init__(409, 1105, "HY000", "GENERATION_MISMATCH. Reconnect and verify pending writes.")
        self.identity = identity
        self.idempotency_key = key


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class _Binding:
    def __init__(self, identity: Optional[ClusterIdentity] = None):
        self.identity = identity
        self.lock = threading.RLock()
        self.closed = False

    def ensure(self, key=None):
        with self.lock:
            if self.closed:
                raise GenerationMismatch(self.identity, key)

    def retire(self):
        with self.lock:
            self.closed = True

    def check(self, headers, key=None):
        expected = self.identity.headers() if self.identity else {}
        for name in ("x-db-cluster-uuid", "x-db-generation"):
            actual = headers.get_all(name, []) if hasattr(headers, "get_all") else (
                [headers[name]] if name in headers else []
            )
            if actual != ([expected[name]] if name in expected else []):
                self.retire()
        self.ensure(key)


class SimpleDbClient:
    """Zero-dependency Python HTTP client for SimpleDB with causal RYW, auto-idempotency, and TLS/mTLS."""

    def __init__(
        self,
        url: str,
        *,
        tenant: str = "default",
        database: str = "default",
        api_key: Optional[str] = None,
        admin_token: Optional[str] = None,
        durability: str = "sync",
        read_preference: str = "auto",
        retry: Optional[RetryPolicy] = None,
        timeout_secs: float = 30.0,
        tls_ca_file: Optional[str] = None,
        tls_client_cert: Optional[str] = None,
        tls_client_key: Optional[str] = None,
        _binding: Optional[_Binding] = None,
    ) -> None:
        self._binding = _binding or _Binding()
        self.base_url = url.rstrip("/")
        self.tenant = tenant
        self.database = database
        self.api_key = api_key
        self.admin_token = admin_token
        self.durability = durability
        self.read_preference = read_preference
        self.retry = retry or RetryPolicy()
        self.timeout_secs = timeout_secs
        self._tls_ca_file = tls_ca_file
        self._tls_client_cert = tls_client_cert
        self._tls_client_key = tls_client_key
        self._ssl_ctx: Optional[ssl.SSLContext] = self._build_ssl_context()
        self._last_lsn = 0
        self._last_global_ts = 0
        self.sql_session_id: Optional[str] = None

    @classmethod
    def native(cls, url: str, **kwargs) -> "SimpleDbClient":
        client = cls(url, **kwargs)
        client._binding = _Binding(client._discover())
        return client

    @property
    def cluster_identity(self) -> Optional[ClusterIdentity]:
        return self._binding.identity

    def retire(self):
        self._binding.retire()

    def _open(self, req):
        # Redirects could send credentials or a bound write to a different target.
        opener = urllib.request.build_opener(_NoRedirect(), urllib.request.HTTPSHandler(context=self._ssl_ctx))
        return opener.open(req, timeout=self.timeout_secs)

    def _discover(self) -> ClusterIdentity:
        req = urllib.request.Request(self.base_url + "/v1/identity", method="GET")
        with self._open(req) as resp:
            if resp.status != 200:
                raise ValueError("Identity discovery failed")
            raw = resp.read(4097)
            if len(raw) > 4096:
                raise ValueError("Oversized discovery response")
            identity = ClusterIdentity(**json.loads(raw))
            _Binding(identity).check(resp.headers)
        return identity

    def _verify_retry(self, key):
        self._binding.ensure(key)
        if self.cluster_identity is not None:
            try:
                if self._discover() != self.cluster_identity:
                    self.retire()
            except (GenerationMismatch, TypeError, ValueError):
                self.retire()
            except urllib.error.HTTPError as exc:
                exc.close()
                if exc.code in (429, 502, 503, 504):
                    raise
                self.retire()
            self._binding.ensure(key)

    def _check_error(self, exc, raw, key):
        self._binding.check(exc.headers, key)
        if exc.code == 409:
            try:
                if json.loads(raw)["error"]["code"] == "GENERATION_MISMATCH":
                    self.retire()
            except (ValueError, TypeError, KeyError):
                pass
        self._binding.ensure(key)

    def _observe(self, response, key):
        with self._binding.lock:
            self._binding.check(response.headers, key)
            lsn = response.headers.get("x-db-lsn")
            ts = response.headers.get("x-db-global-ts")
            catalog = response.headers.get("x-db-catalog-version")
            if ts and ts.isdigit():
                self._last_global_ts = max(self._last_global_ts, int(ts))
            elif not catalog and lsn and lsn.isdigit():
                self.observe_lsn(int(lsn))
            return bool(ts or catalog or lsn)

    def lookup_receipt(self, source: ClusterIdentity, scope: str, key: str, digest: str) -> Dict[str, Any]:
        body = {"source": vars(source), "scope": scope, "key": key, "digest": digest}
        return self._request_json("POST", "/v1/recovery/lookup", None, body, allow_retry=False)

    def _build_ssl_context(self) -> Optional[ssl.SSLContext]:
        if not (self._tls_ca_file or self._tls_client_cert or self.base_url.startswith("https://")):
            return None
        ctx = ssl.create_default_context(cafile=self._tls_ca_file)
        if self._tls_client_cert:
            ctx.load_cert_chain(certfile=self._tls_client_cert, keyfile=self._tls_client_key)
        return ctx

    @property
    def last_lsn(self) -> int:
        return self._last_lsn

    @property
    def last_global_ts(self) -> int:
        return self._last_global_ts

    def observe_lsn(self, lsn: int) -> None:
        with self._binding.lock:
            self._binding.ensure()
            self._last_lsn = max(lsn, self._last_lsn)

    def new_session(self) -> "SimpleDbClient":
        return SimpleDbClient(
            self.base_url,
            tenant=self.tenant,
            database=self.database,
            api_key=self.api_key,
            admin_token=self.admin_token,
            durability=self.durability,
            read_preference=self.read_preference,
            retry=self.retry,
            timeout_secs=self.timeout_secs,
            tls_ca_file=self._tls_ca_file,
            tls_client_cert=self._tls_client_cert,
            tls_client_key=self._tls_client_key,
            _binding=self._binding,
        )

    def open_sql_session(self) -> None:
        if self.sql_session_id is None:
            result = self._request_json("POST", "/v1/sessions", None, {}, allow_retry=False)
            self.sql_session_id = result["session_id"]

    def close_sql_session(self) -> None:
        if self.sql_session_id is not None:
            try:
                self._request_raw("DELETE", f"/v1/sessions/{self.sql_session_id}", None, None, allow_retry=False)
            finally:
                self.sql_session_id = None

    def for_tenant(self, tenant: str, api_key: Optional[str] = None) -> "SimpleDbClient":
        return SimpleDbClient(
            self.base_url,
            tenant=tenant,
            database=self.database,
            api_key=api_key,
            admin_token=self.admin_token,
            durability=self.durability,
            read_preference=self.read_preference,
            retry=self.retry,
            timeout_secs=self.timeout_secs,
            tls_ca_file=self._tls_ca_file,
            tls_client_cert=self._tls_client_cert,
            tls_client_key=self._tls_client_key,
            _binding=self._binding,
        )

    def _build_headers(
        self, extra: Optional[Dict[str, str]] = None, *, is_admin: bool = False
    ) -> Dict[str, str]:
        if is_admin:
            hdrs: Dict[str, str] = {"Content-Type": "application/json"}
            if self.admin_token:
                hdrs["Authorization"] = f"Bearer {self.admin_token}"
        else:
            hdrs = {
                "Content-Type": "application/json",
                "x-db-tenant": self.tenant,
                "x-db-database": self.database,
                "x-db-durability": self.durability.lower(),
                "x-db-read-preference": self.read_preference,
            }
            if self._last_global_ts and not (extra and "x-db-as-of-lsn" in extra):
                hdrs["x-db-min-global-ts"] = str(self._last_global_ts)
            if self.sql_session_id:
                hdrs["X-DB-Session-ID"] = self.sql_session_id
            if self.api_key:
                hdrs["Authorization"] = f"Bearer {self.api_key}"
        if extra:
            hdrs.update(extra)
        self._binding.ensure(hdrs.get("idempotency-key"))
        if self.cluster_identity is not None:
            hdrs.update(self.cluster_identity.headers())
        return hdrs

    def _request_raw(
        self,
        method: str,
        path: str,
        extra_headers: Optional[Dict[str, str]],
        body: Any,
        *,
        allow_retry: bool,
        is_admin: bool = False,
    ) -> tuple[bytes, bool]:
        url = f"{self.base_url}{path}"
        headers = self._build_headers(extra_headers, is_admin=is_admin)
        key = headers.get("idempotency-key")
        lookup = path == "/v1/recovery/lookup"
        if lookup:
            headers.pop("x-db-min-global-ts", None)
            headers.pop("X-DB-Session-ID", None)
        payload = None if body is None else json.dumps(body, default=_json_default_nested, allow_nan=False).encode("utf-8")
        max_attempts = (self.retry.max_retries + 1) if allow_retry else 1
        last_err: Optional[Exception] = None

        for attempt in range(max_attempts):
            req = urllib.request.Request(url, data=payload, headers=headers, method=method)
            try:
                if attempt:
                    self._verify_retry(key)
                self._binding.ensure(key)
                with self._open(req) as resp:
                    self._binding.check(resp.headers, key)
                    raw = resp.read()
                    self._binding.ensure(key)
                    return raw, lookup or self._observe(resp, key)
            except urllib.error.HTTPError as exc:
                try:
                    raw = exc.read()
                finally:
                    exc.close()
                self._check_error(exc, raw, key)
                err = _parse_server_error(exc.code, raw)
                if allow_retry and attempt + 1 < max_attempts and err.retryable:
                    time.sleep(self.retry.delay_for(attempt, exc.headers.get("retry-after")))
                    last_err = err
                    continue
                raise err from None
            except (urllib.error.URLError, TimeoutError, socket.timeout, http.client.HTTPException, OSError) as exc:
                if allow_retry and attempt + 1 < max_attempts:
                    time.sleep(self.retry.delay_for(attempt))
                    last_err = exc
                    continue
                raise

        assert last_err is not None
        raise last_err

    def _request_json(
        self,
        method: str,
        path: str,
        extra_headers: Optional[Dict[str, str]],
        body: Any,
        *,
        allow_retry: bool,
        is_admin: bool = False,
    ) -> Any:
        raw, observed = self._request_raw(
            method, path, extra_headers, body, allow_retry=allow_retry, is_admin=is_admin
        )
        result = json.loads(raw.decode("utf-8")) if raw else {}
        self._binding.ensure((extra_headers or {}).get("idempotency-key"))
        if not observed and isinstance(result, dict) and not is_admin:
            for field in ("lsn", "commit_lsn", "read_lsn"):
                if isinstance(result.get(field), int):
                    self.observe_lsn(result[field])
        return result

    def query(
        self,
        sql: str,
        params: Optional[Sequence[Any]] = None,
        *,
        database: Optional[str] = None,
        durability: Optional[str] = None,
        read_preference: Optional[str] = None,
        min_lsn: Optional[int] = None,
        as_of_lsn: Optional[int] = None,
        idempotency_key: Optional[str] = None,
    ) -> QueryResult:
        extra: Dict[str, str] = {}
        if database:
            extra["x-db-database"] = database
        if durability:
            extra["x-db-durability"] = durability.lower()
        if read_preference:
            extra["x-db-read-preference"] = read_preference
        eff_min_lsn = min_lsn if min_lsn is not None else (self._last_lsn if as_of_lsn is None and self._last_lsn > 0 else None)
        if eff_min_lsn is not None:
            extra["x-db-min-lsn"] = str(eff_min_lsn)
        if as_of_lsn is not None:
            extra["x-db-as-of-lsn"] = str(as_of_lsn)
        idem = idempotency_key or (str(uuid.uuid4()) if _looks_like_write(sql) else None)
        if idem:
            extra["idempotency-key"] = idem

        data = self._request_json(
            "POST",
            "/v1/query",
            extra,
            {"sql": sql, "params": _encode_params(params)},
            allow_retry=True,
        )
        res = QueryResult.from_dict(data)
        return res

    def query_batch(self, queries: Sequence[Statement]) -> QueryBatchResult:
        extra: Dict[str, str] = {}
        if self._last_lsn > 0:
            extra["x-db-min-lsn"] = str(self._last_lsn)
        has_write = any(_looks_like_write(q.sql) for q in queries)
        data = self._request_json(
            "POST",
            "/v1/query/batch",
            extra,
            {"queries": [q.to_dict() for q in queries]},
            allow_retry=not has_write,
        )
        lsn = int(data.get("lsn", 0))
        return QueryBatchResult(
            results=[QueryResult.from_dict(r) for r in data.get("results", [])],
            lsn=lsn,
            node_role=str(data.get("node_role", "primary")),
            duration_ms=float(data.get("duration_ms", 0.0)),
        )

    def tx_batch(
        self,
        statements: Sequence[Statement],
        *,
        isolation: Optional[str] = None,
        durability: Optional[str] = None,
    ) -> BatchTxResult:
        extra: Dict[str, str] = {
            "x-db-read-preference": "primary",
            "idempotency-key": str(uuid.uuid4()),
        }
        if self._last_lsn > 0:
            extra["x-db-min-lsn"] = str(self._last_lsn)
        body: Dict[str, Any] = {"statements": [s.to_dict() for s in statements]}
        if isolation:
            body["isolation"] = isolation
        if durability:
            extra["x-db-durability"] = durability.lower()
            body["durability"] = durability
        data = self._request_json("POST", "/v1/tx/batch", extra, body, allow_retry=True)
        commit_lsn = int(data["commit_lsn"])
        return BatchTxResult(
            results=[QueryResult.from_dict(r) for r in data.get("results", [])],
            commit_lsn=commit_lsn,
            duration_ms=float(data.get("duration_ms", 0.0)),
        )

    def query_stream(
        self,
        sql: str,
        params: Optional[Sequence[Any]] = None,
        *,
        database: Optional[str] = None,
        read_preference: Optional[str] = None,
        as_of_lsn: Optional[int] = None,
    ) -> QueryStream:
        extra: Dict[str, str] = {}
        if database:
            extra["x-db-database"] = database
        if read_preference:
            extra["x-db-read-preference"] = read_preference
        if as_of_lsn is None and self._last_lsn > 0:
            extra["x-db-min-lsn"] = str(self._last_lsn)
        if as_of_lsn is not None:
            extra["x-db-as-of-lsn"] = str(as_of_lsn)

        url = f"{self.base_url}/v1/query/stream"
        headers = self._build_headers(extra)
        payload = json.dumps({"sql": sql, "params": _encode_params(params)}, default=_json_default_nested, allow_nan=False).encode("utf-8")
        req = urllib.request.Request(url, data=payload, headers=headers, method="POST")
        try:
            resp = self._open(req)
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read()
            finally:
                exc.close()
            self._check_error(exc, raw, None)
            raise _parse_server_error(exc.code, raw) from None

        header_line = ""
        try:
            self._binding.check(resp.headers)
            for raw_line in resp:
                decoded = raw_line.decode("utf-8").strip()
                if decoded:
                    header_line = decoded
                    break
            if not header_line:
                resp.close()
                raise RuntimeError("Empty NDJSON stream response")
            header = json.loads(header_line)
            if not self._observe(resp, None):
                self.observe_lsn(int(header.get("lsn", 0)))
        except Exception:
            resp.close()
            raise

        def _row_iter() -> Iterator[List[Any]]:
            for raw_line in resp:
                decoded = raw_line.decode("utf-8").strip()
                if decoded:
                    self._binding.ensure()
                    yield json.loads(decoded)
            self._binding.ensure()

        return QueryStream(header, _row_iter(), closer=resp.close)

    def begin_tx(
        self,
        *,
        isolation: Optional[str] = None,
        read_only: bool = False,
        durability: Optional[str] = None,
    ) -> SimpleDbTransaction:
        extra: Dict[str, str] = {"x-db-read-preference": "primary"}
        if self._last_lsn > 0:
            extra["x-db-min-lsn"] = str(self._last_lsn)
        if durability:
            extra["x-db-durability"] = durability.lower()
        body: Dict[str, Any] = {"read_only": read_only}
        if isolation:
            body["isolation"] = isolation
        data = self._request_json("POST", "/v1/tx/begin", extra, body, allow_retry=True)
        read_lsn = int(data["read_lsn"])
        return SimpleDbTransaction(
            self,
            tx_id=str(data["tx_id"]),
            read_lsn=read_lsn,
            expires_in_secs=int(data.get("expires_in_secs", 30)),
            durability=durability,
        )

    def transaction(
        self,
        *,
        isolation: Optional[str] = None,
        read_only: bool = False,
        durability: Optional[str] = None,
    ) -> SimpleDbTransaction:
        return self.begin_tx(isolation=isolation, read_only=read_only, durability=durability)

    def run_transaction(
        self,
        fn: Callable[[SimpleDbTransaction], T],
        *,
        isolation: Optional[str] = None,
        durability: Optional[str] = None,
    ) -> T:
        max_attempts = self.retry.max_retries + 1
        for attempt in range(max_attempts):
            tx = self.begin_tx(isolation=isolation, durability=durability)
            try:
                res = fn(tx)
            except SimpleDbError as err:
                try:
                    tx.rollback()
                except Exception:
                    pass
                if err.retryable and attempt + 1 < max_attempts:
                    time.sleep(self.retry.delay_for(attempt))
                    continue
                raise
            except Exception:
                try:
                    tx.rollback()
                except Exception:
                    pass
                raise
            try:
                tx.commit()
                return res
            except SimpleDbError as err:
                if not tx._finished:
                    try:
                        tx.rollback()
                    except Exception:
                        pass
                # Never re-run fn(tx) on ambiguous commit outcome (502/503/504/network)
                if err.retryable and err.http_status not in (0, 502, 503, 504) and attempt + 1 < max_attempts:
                    time.sleep(self.retry.delay_for(attempt))
                    continue
                raise
        raise RuntimeError("Transaction retries exhausted")

    # --- Health & Admin Helpers ---

    def health(self) -> Dict[str, Any]:
        return self._request_json("GET", "/v1/health", None, None, allow_retry=True, is_admin=True)

    def admin_create_tenant(
        self, slug: str, quota: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        body: Dict[str, Any] = {"slug": slug}
        if quota is not None:
            body["quota"] = quota
        return self._request_json("POST", "/v1/admin/tenants", None, body, allow_retry=False, is_admin=True)

    def admin_diagnostics(self, kind: str) -> Dict[str, Any]:
        encoded = urllib.parse.quote(kind, safe="")
        return self._request_json(
            "GET", f"/v1/admin/diagnostics/{encoded}", None, None, allow_retry=True, is_admin=True
        )

    def admin_kill_txn(self, tx_id: str) -> Dict[str, Any]:
        encoded = urllib.parse.quote(tx_id, safe="")
        return self._request_json(
            "POST", f"/v1/admin/diagnostics/txns/{encoded}/kill", None, {}, allow_retry=False, is_admin=True
        )
