"""Lightweight SQLAlchemy 2.0 Dialect built on top of `simpledb_sdk.dbapi` (PEP 249)."""
from __future__ import annotations

from typing import Any, Dict, List, Tuple

from . import dbapi as simpledb_dbapi

try:
    from sqlalchemy.dialects.mysql.base import MySQLDialect as _BaseDialect
except ImportError:
    class _BaseDialect:  # type: ignore[no-redef]
        name = "mysql"
        driver = "simpledb"


class SimpleDbDialect(_BaseDialect):
    name = "simpledb"
    driver = "http"
    default_paramstyle = "format"
    supports_native_boolean = True
    supports_sane_rowcount = True
    supports_sane_multi_rowcount = True

    @classmethod
    def import_dbapi(cls) -> Any:
        return simpledb_dbapi

    @classmethod
    def dbapi(cls) -> Any:
        return simpledb_dbapi

    def create_connect_args(self, url: Any) -> Tuple[List[Any], Dict[str, Any]]:
        query = dict(getattr(url, "query", {}) or {})
        scheme = "https" if query.get("tls") in ("1", "true") else "http"
        host = getattr(url, "host", None) or "127.0.0.1"
        port = getattr(url, "port", None) or 8000
        database = getattr(url, "database", None) or "default"
        kwargs: Dict[str, Any] = {
            "tenant": getattr(url, "username", None) or query.get("tenant", "default"),
            "database": database,
            "api_key": getattr(url, "password", None) or query.get("api_key"),
            "ca_cert": query.get("ca_cert"),
            "client_cert": query.get("client_cert"),
            "client_key": query.get("client_key"),
        }
        return [f"{scheme}://{host}:{port}"], kwargs

    def _detect_charset(self, connection: Any) -> str:
        return "utf8mb4"

    def _extract_error_code(self, exception: Any) -> Any:
        errno = getattr(exception, "errno", None)
        if errno is not None:
            return errno
        if getattr(exception, "args", None) and isinstance(exception.args[0], int):
            return exception.args[0]
        return None

    def do_ping(self, dbapi_connection: Any) -> bool:
        try:
            dbapi_connection.ping(False)
            return True
        except simpledb_dbapi.OperationalError:
            return False


def register_sqlalchemy_dialect() -> bool:
    """Registers `simpledb+http://` with SQLAlchemy if SQLAlchemy is installed."""
    try:
        from sqlalchemy.dialects import registry
        registry.register("simpledb.http", "simpledb_sdk.sqlalchemy_dialect", "SimpleDbDialect")
        registry.register("simpledb", "simpledb_sdk.sqlalchemy_dialect", "SimpleDbDialect")
        return True
    except ImportError:
        return False
