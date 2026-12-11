"""Lightweight SQLAlchemy 2.0 Dialect built on top of `simpledb_sdk.dbapi` (PEP 249)."""
from __future__ import annotations

import json
from typing import Any, Dict, List, Tuple

from . import dbapi as simpledb_dbapi

try:
    from sqlalchemy.dialects.mysql.base import MySQLDialect as _BaseDialect, MySQLExecutionContext
    from sqlalchemy import types as sqltypes

    _EXPRESSION_DECODERS = {
        sqltypes.Numeric: simpledb_dbapi._RESULT_DECODERS["DECIMAL"],
        sqltypes.LargeBinary()._type_affinity: bytes.fromhex,
        sqltypes.Date: simpledb_dbapi._RESULT_DECODERS["DATE"],
        sqltypes.DateTime: simpledb_dbapi._RESULT_DECODERS["DATETIME"],
    }

    class _ExecutionContext(MySQLExecutionContext):
        def get_result_processor(self, type_: Any, colname: str, coltype: Any) -> Any:
            process = super().get_result_processor(type_, colname, coltype)
            if coltype != "ANY":
                return process
            # Expressions and grouped projections can lack a declared wire type.
            # Recover the native value before running application TypeDecorators.
            decode = _EXPRESSION_DECODERS.get(type_._type_affinity)
            if decode is None:
                return process

            def convert(value: Any) -> Any:
                if isinstance(value, str):
                    value = decode(value)
                return process(value) if process else value
            return convert

except ImportError:
    _ExecutionContext = None

    class _BaseDialect:  # type: ignore[no-redef]
        name = "mysql"
        driver = "simpledb"


class SimpleDbDialect(_BaseDialect):
    name = "mysql"
    driver = "http"
    execution_ctx_cls = _ExecutionContext
    supports_statement_cache = True
    default_paramstyle = "format"
    supports_sane_rowcount = True
    supports_sane_multi_rowcount = True

    supports_native_decimal = True

    def __init__(self, *args: Any, json_deserializer: Any = None, **kwargs: Any) -> None:
        # The HTTP transport has already decoded JSON, including scalar strings.
        super().__init__(*args, **kwargs)
        if json_deserializer is None:
            self._json_deserializer = lambda value: value
        else:
            self._json_deserializer = lambda value: json_deserializer(json.dumps(value))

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
            "sql_session": True,
            "tenant": getattr(url, "username", None) or query.get("tenant", "default"),
            "database": database,
            "api_key": getattr(url, "password", None) or query.get("api_key"),
            "ca_cert": query.get("ca_cert"),
            "client_cert": query.get("client_cert"),
            "client_key": query.get("client_key"),
        }
        return [f"{scheme}://{host}:{port}"], kwargs

    def _fetch_setting(self, connection: Any, setting_name: str) -> Any:
        with connection.exec_driver_sql("SHOW VARIABLES") as result:
            return dict(result.all()).get(setting_name)

    def _get_server_version_info(self, connection: Any) -> Tuple[int, ...]:
        return self._parse_server_version(self._fetch_setting(connection, "version"))

    def _get_default_schema_name(self, connection: Any) -> str:
        return connection.connection.dbapi_connection._client.database

    def get_isolation_level_values(self, dbapi_connection: Any) -> Tuple[str, ...]:
        return ("REPEATABLE READ", "READ COMMITTED", "AUTOCOMMIT")

    def get_isolation_level(self, dbapi_connection: Any) -> str:
        return dbapi_connection.isolation_level

    def set_isolation_level(self, dbapi_connection: Any, level: str) -> None:
        dbapi_connection.autocommit = level == "AUTOCOMMIT"
        if not dbapi_connection.autocommit:
            dbapi_connection.isolation_level = level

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
        except simpledb_dbapi.Error:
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
