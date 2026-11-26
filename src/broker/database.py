"""Database adapters abstracting SQLite and MySQL transactional semantics."""

from __future__ import annotations

import sqlite3
import threading
from abc import ABC, abstractmethod
from contextlib import contextmanager
from datetime import datetime, timezone
from enum import StrEnum
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, Protocol, Sequence

from src.broker.schema import MYSQL_DDL_STATEMENTS, SQLITE_DDL_STATEMENTS


class DatabaseDialect(StrEnum):
    """Supported SQL database dialects."""

    SQLITE = "sqlite"
    MYSQL = "mysql"


class CursorProtocol(Protocol):
    """Minimal DB-API cursor interface used by the broker."""

    rowcount: int
    description: Sequence[Any] | None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> Any: ...
    def fetchone(self) -> Any: ...
    def fetchall(self) -> list[Any]: ...
    def close(self) -> None: ...


class TransactionSession:
    """Wrapper around a database cursor inside an active transaction."""

    def __init__(self, cursor: CursorProtocol, placeholder: str) -> None:
        self._cursor = cursor
        self._placeholder = placeholder

    def _adapt_sql(self, sql: str) -> str:
        if self._placeholder == "?":
            return sql
        return sql.replace("?", self._placeholder)

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        """Execute a statement and return affected row count."""
        self._cursor.execute(self._adapt_sql(sql), params)
        return int(self._cursor.rowcount)

    def fetch_one(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        """Execute a query and return a single row as a dict, or None."""
        self._cursor.execute(self._adapt_sql(sql), params)
        row = self._cursor.fetchone()
        if row is None:
            return None
        return self._row_to_dict(row)

    def fetch_all(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        """Execute a query and return all rows as dicts."""
        self._cursor.execute(self._adapt_sql(sql), params)
        rows = self._cursor.fetchall()
        return [self._row_to_dict(row) for row in rows]

    def _row_to_dict(self, row: Any) -> dict[str, Any]:
        if isinstance(row, Mapping):
            return dict(row)
        if isinstance(row, sqlite3.Row):
            return {key: row[key] for key in row.keys()}
        columns = [col[0] for col in (self._cursor.description or ())]
        return dict(zip(columns, row, strict=True))


class DatabaseAdapter(ABC):
    """Abstract transactional database adapter for QueuePulse."""

    dialect: DatabaseDialect
    placeholder: str

    @abstractmethod
    def initialize_schema(self) -> None:
        """Create tables and indexes idempotently."""

    @abstractmethod
    @contextmanager
    def transaction(self, immediate: bool = False) -> Iterator[TransactionSession]:
        """Yield a TransactionSession wrapped in an atomic DB transaction."""

    @abstractmethod
    def format_dt(self, dt: datetime) -> str:
        """Convert a UTC datetime to the dialect's canonical wire format."""

    @abstractmethod
    def parse_dt(self, value: str | datetime | None) -> datetime | None:
        """Parse a database timestamp value into a timezone-aware UTC datetime."""

    @abstractmethod
    def close(self) -> None:
        """Release all open database connections."""

    @property
    def supports_for_update_skip_locked(self) -> bool:
        """Return True if the engine supports ``SELECT ... FOR UPDATE SKIP LOCKED``."""
        return self.dialect == DatabaseDialect.MYSQL


class SQLiteAdapter(DatabaseAdapter):
    """Thread-safe SQLite adapter using WAL mode and BEGIN IMMEDIATE locking."""

    dialect = DatabaseDialect.SQLITE
    placeholder = "?"
    _ISO_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"

    def __init__(self, db_path: str | Path = ":memory:", busy_timeout_ms: int = 10_000) -> None:
        self._raw_path = str(db_path)
        self._busy_timeout_ms = busy_timeout_ms
        self._is_shared_memory = self._raw_path == ":memory:"
        if self._raw_path != ":memory:" and not self._raw_path.startswith("file:"):
            Path(self._raw_path).parent.mkdir(parents=True, exist_ok=True)

        self._local = threading.local()
        self._all_conns_lock = threading.Lock()
        self._all_conns: list[sqlite3.Connection] = []
        # Serialize in-memory DB access across threads when using ":memory:"
        self._memory_lock = threading.RLock()
        self._shared_memory_conn: sqlite3.Connection | None = None

    def _create_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._raw_path,
            timeout=self._busy_timeout_ms / 1000.0,
            isolation_level=None,  # Explicit BEGIN / COMMIT / ROLLBACK control
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {self._busy_timeout_ms};")
        conn.execute("PRAGMA foreign_keys = ON;")
        if not self._is_shared_memory:
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
        return conn

    def _get_connection(self) -> sqlite3.Connection:
        if self._is_shared_memory:
            with self._all_conns_lock:
                if self._shared_memory_conn is None:
                    self._shared_memory_conn = self._create_connection()
                    self._all_conns.append(self._shared_memory_conn)
                return self._shared_memory_conn

        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._create_connection()
            self._local.conn = conn
            with self._all_conns_lock:
                self._all_conns.append(conn)
        return conn

    def initialize_schema(self) -> None:
        with self.transaction(immediate=True) as tx:
            for stmt in SQLITE_DDL_STATEMENTS:
                tx.execute(stmt)

    @contextmanager
    def transaction(self, immediate: bool = False) -> Iterator[TransactionSession]:
        if self._is_shared_memory:
            self._memory_lock.acquire()
        try:
            conn = self._get_connection()
            begin_stmt = "BEGIN IMMEDIATE" if immediate else "BEGIN"
            conn.execute(begin_stmt)
            cursor = conn.cursor()
            try:
                yield TransactionSession(cursor, self.placeholder)
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            finally:
                cursor.close()
        finally:
            if self._is_shared_memory:
                self._memory_lock.release()

    def format_dt(self, dt: datetime) -> str:
        utc_dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        return utc_dt.strftime(self._ISO_FORMAT)

    def parse_dt(self, value: str | datetime | None) -> datetime | None:
        if value is None:
            return None
        if isinstance(value, datetime):
            return (
                value.astimezone(timezone.utc)
                if value.tzinfo
                else value.replace(tzinfo=timezone.utc)
            )
        normalized = value.replace("Z", "+00:00")
        parsed = datetime.fromisoformat(normalized)
        return (
            parsed.astimezone(timezone.utc)
            if parsed.tzinfo
            else parsed.replace(tzinfo=timezone.utc)
        )

    def close(self) -> None:
        with self._all_conns_lock:
            for conn in self._all_conns:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            self._all_conns.clear()
            self._shared_memory_conn = None


class MySQLAdapter(DatabaseAdapter):
    """MySQL 8+ adapter utilizing InnoDB ``SELECT ... FOR UPDATE SKIP LOCKED``."""

    dialect = DatabaseDialect.MYSQL
    placeholder = "%s"
    _MYSQL_DT_FORMAT = "%Y-%m-%d %H:%M:%S.%f"

    def __init__(
        self,
        connection_factory: Callable[[], Any] | None = None,
        *,
        host: str = "127.0.0.1",
        port: int = 3306,
        user: str = "root",
        password: str = "",
        database: str = "queuepulse",
    ) -> None:
        self._connection_factory = connection_factory
        self._conn_params = {
            "host": host,
            "port": port,
            "user": user,
            "password": password,
            "database": database,
        }
        self._local = threading.local()
        self._all_conns_lock = threading.Lock()
        self._all_conns: list[Any] = []

    def _create_connection(self) -> Any:
        if self._connection_factory is not None:
            return self._connection_factory()

        try:
            import pymysql  # type: ignore[import-not-found]

            return pymysql.connect(
                host=self._conn_params["host"],
                port=self._conn_params["port"],
                user=self._conn_params["user"],
                password=self._conn_params["password"],
                database=self._conn_params["database"],
                autocommit=False,
                charset="utf8mb4",
                cursorclass=pymysql.cursors.DictCursor,
            )
        except ImportError as exc:
            raise RuntimeError(
                "MySQLAdapter requires 'pymysql' (or a custom connection_factory). "
                "Install with: pip install pymysql"
            ) from exc

    def _get_connection(self) -> Any:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._create_connection()
            self._local.conn = conn
            with self._all_conns_lock:
                self._all_conns.append(conn)
        elif hasattr(conn, "ping"):
            conn.ping(reconnect=True)
        return conn

    def initialize_schema(self) -> None:
        with self.transaction(immediate=True) as tx:
            for stmt in MYSQL_DDL_STATEMENTS:
                tx.execute(stmt)

    @contextmanager
    def transaction(self, immediate: bool = False) -> Iterator[TransactionSession]:
        _ = immediate
        conn = self._get_connection()
        if hasattr(conn, "begin"):
            conn.begin()
        cursor = conn.cursor()
        try:
            yield TransactionSession(cursor, self.placeholder)
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            cursor.close()

    def format_dt(self, dt: datetime) -> str:
        utc_dt = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        return utc_dt.strftime(self._MYSQL_DT_FORMAT)

    def parse_dt(self, value: str | datetime | None) -> datetime | None:
        if value is None:
            return None
        if isinstance(value, datetime):
            return (
                value.astimezone(timezone.utc)
                if value.tzinfo
                else value.replace(tzinfo=timezone.utc)
            )
        parsed = datetime.strptime(value, self._MYSQL_DT_FORMAT)
        return parsed.replace(tzinfo=timezone.utc)

    def close(self) -> None:
        with self._all_conns_lock:
            for conn in self._all_conns:
                try:
                    conn.close()
                except Exception:
                    pass
            self._all_conns.clear()
