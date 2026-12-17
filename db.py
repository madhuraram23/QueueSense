"""Database abstraction supporting MySQL (primary) and SQLite (local fallback)."""

from __future__ import annotations

import logging
import os
import queue
import sqlite3
import threading
from contextlib import contextmanager
from datetime import date, datetime
from typing import Any, Iterator

from werkzeug.security import generate_password_hash

logger = logging.getLogger(__name__)

try:
    import mysql.connector
    from mysql.connector import Error as MySQLError
    from mysql.connector import pooling as mysql_pooling
except ImportError:  # pragma: no cover - optional if mysql-connector is absent
    mysql = None
    MySQLError = Exception
    mysql_pooling = None


MYSQL_DDL_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS users (
      id INT AUTO_INCREMENT PRIMARY KEY,
      name VARCHAR(120) NOT NULL,
      phone_email VARCHAR(191) NOT NULL UNIQUE,
      password_hash VARCHAR(255) NULL,
      created_at DATETIME NOT NULL
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS admins (
      id INT AUTO_INCREMENT PRIMARY KEY,
      username VARCHAR(80) NOT NULL UNIQUE,
      password_hash VARCHAR(255) NOT NULL,
      created_at DATETIME NOT NULL
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS services (
      id INT AUTO_INCREMENT PRIMARY KEY,
      name VARCHAR(120) NOT NULL UNIQUE,
      avg_service_minutes INT NOT NULL DEFAULT 5,
      status ENUM('active', 'paused') NOT NULL DEFAULT 'active'
    ) ENGINE=InnoDB
    """,
    """
    CREATE TABLE IF NOT EXISTS tokens (
      id INT AUTO_INCREMENT PRIMARY KEY,
      token_no INT NOT NULL,
      token_date DATE NOT NULL,
      user_id INT NOT NULL,
      service_id INT NOT NULL,
      status ENUM('waiting', 'serving', 'completed', 'cancelled', 'skipped') NOT NULL DEFAULT 'waiting',
      created_at DATETIME NOT NULL,
      served_at DATETIME NULL,
      completed_at DATETIME NULL,
      CONSTRAINT fk_tokens_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
      CONSTRAINT fk_tokens_service FOREIGN KEY (service_id) REFERENCES services(id) ON DELETE CASCADE,
      CONSTRAINT uq_service_date_token UNIQUE (service_id, token_date, token_no),
      INDEX idx_tokens_service_date_status (service_id, token_date, status),
      INDEX idx_tokens_user_service_status (user_id, service_id, status)
    ) ENGINE=InnoDB
    """,
]

SQLITE_DDL_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS users (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL,
      phone_email TEXT NOT NULL UNIQUE,
      password_hash TEXT NULL,
      created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS admins (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      username TEXT NOT NULL UNIQUE,
      password_hash TEXT NOT NULL,
      created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS services (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL UNIQUE,
      avg_service_minutes INTEGER NOT NULL DEFAULT 5,
      status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paused'))
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS tokens (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      token_no INTEGER NOT NULL,
      token_date TEXT NOT NULL,
      user_id INTEGER NOT NULL,
      service_id INTEGER NOT NULL,
      status TEXT NOT NULL DEFAULT 'waiting'
        CHECK (status IN ('waiting', 'serving', 'completed', 'cancelled', 'skipped')),
      created_at TEXT NOT NULL,
      served_at TEXT NULL,
      completed_at TEXT NULL,
      FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
      FOREIGN KEY (service_id) REFERENCES services(id) ON DELETE CASCADE,
      UNIQUE (service_id, token_date, token_no)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_tokens_service_date_status
      ON tokens (service_id, token_date, status)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_tokens_user_service_status
      ON tokens (user_id, service_id, status)
    """,
]

DEFAULT_SERVICES = [
    ("General Inquiry", 5, "active"),
    ("Account Services", 8, "active"),
    ("Technical Support", 12, "active"),
    ("Billing & Payments", 6, "active"),
]


def now_str() -> str:
    """Return local timestamp formatted consistently for MySQL DATETIME and SQLite TEXT."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def today_str() -> str:
    """Return today's local date formatted as YYYY-MM-DD."""
    return date.today().isoformat()


def parse_dt(value: Any) -> datetime | None:
    """Parse a datetime object or string from either MySQL or SQLite."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value))


def serialize_dt(value: Any) -> str | None:
    """Convert a datetime or date value to an ISO-8601 string."""
    if value is None:
        return None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)


class TransactionContext:
    """Uniform parameterized query interface inside a database transaction."""

    def __init__(self, conn: Any, backend: str) -> None:
        self.conn = conn
        self.backend = backend

    def _prepare(self, sql: str) -> str:
        if self.backend == "sqlite":
            return sql.replace("%s", "?")
        return sql

    def query_one(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        cur = self._cursor()
        try:
            cur.execute(self._prepare(sql), params)
            row = cur.fetchone()
            return dict(row) if row is not None else None
        finally:
            cur.close()

    def query_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        cur = self._cursor()
        try:
            cur.execute(self._prepare(sql), params)
            rows = cur.fetchall()
            return [dict(r) for r in rows]
        finally:
            cur.close()

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        cur = self._cursor()
        try:
            cur.execute(self._prepare(sql), params)
            return cur.lastrowid if cur.lastrowid is not None else 0
        finally:
            cur.close()

    def rowcount_execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        cur = self._cursor()
        try:
            cur.execute(self._prepare(sql), params)
            return cur.rowcount
        finally:
            cur.close()

    def lock_service_row(self, service_id: int) -> dict[str, Any] | None:
        """Fetch service row with a row-level write lock in MySQL (SQLite uses BEGIN IMMEDIATE)."""
        sql = "SELECT id, name, avg_service_minutes, status FROM services WHERE id = %s"
        if self.backend == "mysql":
            sql += " FOR UPDATE"
        return self.query_one(sql, (service_id,))

    def _cursor(self) -> Any:
        if self.backend == "mysql":
            return self.conn.cursor(dictionary=True)
        return self.conn.cursor()


class Database:
    """Manages connections, schema initialization, seeding, and transactions."""

    def __init__(self, config: Any) -> None:
        self.config = config
        self.backend = self._resolve_backend()
        self._sqlite_lock = threading.RLock()
        self._sqlite_pool: queue.LifoQueue[sqlite3.Connection] = queue.LifoQueue(maxsize=12)
        self._mysql_pool = self._create_mysql_pool() if self.backend == "mysql" else None
        self.init_schema_and_seed()

    def _create_mysql_pool(self) -> Any:  # pragma: no cover - depends on external MySQL daemon
        return mysql_pooling.MySQLConnectionPool(
            pool_name="queuesense_pool",
            pool_size=10,
            pool_reset_session=True,
            host=self.config.MYSQL_HOST,
            port=self.config.MYSQL_PORT,
            user=self.config.MYSQL_USER,
            password=self.config.MYSQL_PASSWORD,
            database=self.config.MYSQL_DATABASE,
            autocommit=False,
        )

    def _resolve_backend(self) -> str:
        requested = getattr(self.config, "DB_BACKEND", "auto")
        if requested == "sqlite":
            return "sqlite"

        if mysql is None:
            if requested == "mysql":
                raise RuntimeError("mysql-connector-python is required when DB_BACKEND='mysql'.")
            logger.warning("mysql-connector-python not available; falling back to SQLite.")
            return "sqlite"

        if self._can_connect_mysql():
            return "mysql"

        if requested == "mysql":
            raise RuntimeError(
                f"Cannot connect to MySQL at {self.config.MYSQL_HOST}:{self.config.MYSQL_PORT}."
            )

        logger.warning(
            "MySQL server unreachable at %s:%s; using SQLite fallback at %s.",
            self.config.MYSQL_HOST,
            self.config.MYSQL_PORT,
            self.config.SQLITE_PATH,
        )
        return "sqlite"

    def _can_connect_mysql(self) -> bool:
        try:
            conn = mysql.connector.connect(
                host=self.config.MYSQL_HOST,
                port=self.config.MYSQL_PORT,
                user=self.config.MYSQL_USER,
                password=self.config.MYSQL_PASSWORD,
                connection_timeout=2,
            )
            cur = conn.cursor()
            cur.execute(
                f"CREATE DATABASE IF NOT EXISTS `{self.config.MYSQL_DATABASE}` "
                "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
            )
            cur.close()
            conn.close()
            return True
        except Exception as exc:  # pragma: no cover - depends on external MySQL daemon
            logger.debug("MySQL connection probe failed: %s", exc)
            return False

    def _connect(self) -> Any:
        if self.backend == "mysql":
            if self._mysql_pool is not None:
                return self._mysql_pool.get_connection()
            return mysql.connector.connect(
                host=self.config.MYSQL_HOST,
                port=self.config.MYSQL_PORT,
                user=self.config.MYSQL_USER,
                password=self.config.MYSQL_PASSWORD,
                database=self.config.MYSQL_DATABASE,
                autocommit=False,
            )

        try:
            return self._sqlite_pool.get_nowait()
        except queue.Empty:
            pass

        db_dir = os.path.dirname(os.path.abspath(self.config.SQLITE_PATH))
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        conn = sqlite3.connect(
            self.config.SQLITE_PATH,
            timeout=30.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 30000")
        return conn

    def _release_sqlite(self, conn: sqlite3.Connection, healthy: bool) -> None:
        if healthy:
            try:
                self._sqlite_pool.put_nowait(conn)
                return
            except queue.Full:
                pass
        try:
            conn.close()
        except Exception:
            pass

    @contextmanager
    def transaction(self, write: bool = True) -> Iterator[TransactionContext]:
        """Execute work inside an atomic transaction (serialized for concurrent writes)."""
        if self.backend == "sqlite":
            lock = self._sqlite_lock if write else None
            if lock is not None:
                lock.acquire()
            conn = self._connect()
            healthy = True
            try:
                conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                ctx = TransactionContext(conn, "sqlite")
                yield ctx
                conn.commit()
            except Exception:
                healthy = False
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                self._release_sqlite(conn, healthy)
                if lock is not None:
                    lock.release()
        else:
            conn = self._connect()
            try:
                conn.start_transaction()
                ctx = TransactionContext(conn, "mysql")
                yield ctx
                conn.commit()
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                conn.close()

    def init_schema_and_seed(self) -> None:
        """Create tables if missing and insert default admin and services if empty."""
        if self.backend == "sqlite":
            conn = self._connect()
            try:
                conn.execute("PRAGMA journal_mode = WAL")
                conn.execute("PRAGMA synchronous = NORMAL")
            finally:
                self._release_sqlite(conn, True)

        statements = MYSQL_DDL_STATEMENTS if self.backend == "mysql" else SQLITE_DDL_STATEMENTS
        with self.transaction(write=True) as tx:
            for stmt in statements:
                tx.execute(stmt)

            admin_count = tx.query_one("SELECT COUNT(*) AS cnt FROM admins")["cnt"]
            if admin_count == 0:
                tx.execute(
                    "INSERT INTO admins (username, password_hash, created_at) VALUES (%s, %s, %s)",
                    (
                        self.config.DEFAULT_ADMIN_USERNAME,
                        generate_password_hash(self.config.DEFAULT_ADMIN_PASSWORD),
                        now_str(),
                    ),
                )

            service_count = tx.query_one("SELECT COUNT(*) AS cnt FROM services")["cnt"]
            if service_count == 0:
                for name, avg_minutes, status in DEFAULT_SERVICES:
                    tx.execute(
                        "INSERT INTO services (name, avg_service_minutes, status) VALUES (%s, %s, %s)",
                        (name, avg_minutes, status),
                    )
