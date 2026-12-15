"""SQLite plumbing: connection management, schema and busy-tolerant transactions.

Design notes
------------
* WAL is mandatory. It lets the 16 worker processes read concurrently with a
  writer, which is what makes a single-file SQLite database viable as the
  coordination point.
* Every mutating statement runs inside ``BEGIN IMMEDIATE``. Taking the write
  lock up front means a transaction never has to *upgrade* from reader to
  writer, which is the classic source of unrecoverable ``SQLITE_BUSY`` errors.
* ``SQLITE_BUSY`` is still expected under 16-process contention and during
  externally injected lock storms, so the whole transaction body is retried
  with jittered backoff. Retrying a *body* is safe because every mutating
  operation in :mod:`crashflow.store` is written to be re-entrant: it re-reads
  the row state inside the transaction and re-checks the fencing token.
"""

from __future__ import annotations

import os
import random
import sqlite3
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

T = TypeVar("T")

SCHEMA_VERSION = 2

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS counters (
    name  TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS control (
    key   TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS stop_requests (
    worker_id TEXT PRIMARY KEY,
    ts        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
    id               TEXT PRIMARY KEY,
    type             TEXT NOT NULL,
    payload          TEXT NOT NULL,
    state            TEXT NOT NULL DEFAULT 'pending',
    priority         INTEGER NOT NULL DEFAULT 0,
    pending_deps     INTEGER NOT NULL DEFAULT 0,
    attempt          INTEGER NOT NULL DEFAULT 0,
    max_attempts     INTEGER NOT NULL DEFAULT 3,
    reclaims         INTEGER NOT NULL DEFAULT 0,
    max_reclaims     INTEGER NOT NULL DEFAULT 100,
    runs             INTEGER NOT NULL DEFAULT 0,
    owner            TEXT,
    fencing_token    INTEGER,
    lease_expires_at INTEGER,
    lease_ms         INTEGER,
    granted_lease_ms INTEGER,
    timeout_ms       INTEGER,
    next_run_at      INTEGER NOT NULL DEFAULT 0,
    idempotency_key  TEXT NOT NULL,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    started_at       INTEGER,
    finished_at      INTEGER,
    result           TEXT,
    error            TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_idem ON tasks(idempotency_key);
CREATE INDEX IF NOT EXISTS idx_tasks_ready ON tasks(state, pending_deps, next_run_at);
CREATE INDEX IF NOT EXISTS idx_tasks_lease ON tasks(state, lease_expires_at)
    WHERE state = 'running';
CREATE INDEX IF NOT EXISTS idx_tasks_owner ON tasks(owner, state);
CREATE INDEX IF NOT EXISTS idx_tasks_claimable ON tasks(priority, created_at, id)
    WHERE state = 'pending' AND pending_deps = 0;

CREATE TABLE IF NOT EXISTS task_deps (
    task_id       TEXT NOT NULL,
    depends_on_id TEXT NOT NULL,
    PRIMARY KEY (task_id, depends_on_id)
);

CREATE INDEX IF NOT EXISTS idx_deps_parent ON task_deps(depends_on_id);

CREATE TABLE IF NOT EXISTS events (
    seq           INTEGER PRIMARY KEY AUTOINCREMENT,
    ts            INTEGER NOT NULL,
    task_id       TEXT,
    worker_id     TEXT,
    event         TEXT NOT NULL,
    fencing_token INTEGER,
    attempt       INTEGER,
    detail        TEXT
);

CREATE INDEX IF NOT EXISTS idx_events_task ON events(task_id, seq);
CREATE INDEX IF NOT EXISTS idx_events_type ON events(event, seq);

CREATE TABLE IF NOT EXISTS checkpoints (
    task_id       TEXT PRIMARY KEY,
    data          TEXT NOT NULL,
    updated_at    INTEGER NOT NULL,
    fencing_token INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS approvals (
    task_id      TEXT NOT NULL,
    action       TEXT NOT NULL,
    details      TEXT NOT NULL,
    decision     TEXT NOT NULL DEFAULT 'pending',
    reason       TEXT,
    requested_at INTEGER NOT NULL,
    requested_by TEXT,
    decided_at   INTEGER,
    PRIMARY KEY (task_id, action)
);

CREATE TABLE IF NOT EXISTS uncertain_effects (
    task_id       TEXT NOT NULL,
    effect        TEXT NOT NULL,
    details       TEXT NOT NULL,
    started_at    INTEGER NOT NULL,
    fencing_token INTEGER NOT NULL,
    PRIMARY KEY (task_id, effect)
);
"""

_SEED = (
    (
        "INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
        "schema_version",
        str(SCHEMA_VERSION),
    ),
    (
        "INSERT INTO counters(name, value) VALUES (?, ?) ON CONFLICT(name) DO NOTHING",
        "fencing",
        0,
    ),
    (
        "INSERT INTO control(key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
        "shutdown_requested_at",
        0,
    ),
)


class Database:
    """Thread-safe handle to one SQLite file, one connection per thread."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        busy_timeout_ms: int = 30_000,
        durability: str = "normal",
        max_retries: int = 14,
        retry_base_s: float = 0.002,
        retry_cap_s: float = 0.5,
    ) -> None:
        self.path = str(Path(path))
        self.busy_timeout_ms = int(busy_timeout_ms)
        self.durability = durability.lower()
        if self.durability not in {"full", "normal", "off"}:
            raise ValueError("durability must be one of full|normal|off")
        self.max_retries = int(max_retries)
        self.retry_base_s = retry_base_s
        self.retry_cap_s = retry_cap_s
        self._local = threading.local()
        self._all_conns: list[sqlite3.Connection] = []
        self._all_lock = threading.Lock()
        self._closed = False

    # ------------------------------------------------------------------ setup

    def _new_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path,
            timeout=self.busy_timeout_ms / 1000.0,
            isolation_level=None,  # we manage BEGIN/COMMIT explicitly
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(f"PRAGMA synchronous = {self.durability.upper()}")
        conn.execute("PRAGMA temp_store = MEMORY")
        with self._all_lock:
            self._all_conns.append(conn)
        return conn

    def connection(self) -> sqlite3.Connection:
        if self._closed:
            raise sqlite3.ProgrammingError("database handle is closed")
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._new_connection()
            self._local.conn = conn
        return conn

    def set_journal_mode(self, mode: str = "WAL") -> str:
        """Switch the journal mode (persistent, needs to succeed at least once)."""
        allowed = {"WAL", "DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"}
        if mode.upper() not in allowed:
            raise ValueError(f"unsupported journal mode {mode!r}")
        row = self._with_retry(
            lambda: self.connection().execute(f"PRAGMA journal_mode = {mode.upper()}").fetchone()
        )
        return row[0]

    def initialize(self) -> None:
        """Create the schema. Safe to call concurrently from many processes."""
        parent = Path(self.path).parent
        if str(parent) and not parent.exists():
            parent.mkdir(parents=True, exist_ok=True)

        def _set_wal() -> None:
            self.set_journal_mode("WAL")

        self._with_retry(_set_wal)

        def _create(conn: sqlite3.Connection) -> None:
            for statement in _schema_statements():
                conn.execute(statement)
            for sql, key, value in _SEED:
                conn.execute(sql, (key, value))

        self.write(_create)
        self._check_schema_version()

    def _check_schema_version(self) -> None:
        row = self.query_one("SELECT value FROM meta WHERE key = 'schema_version'")
        found = None if row is None else int(row["value"])
        if found == SCHEMA_VERSION:
            return
        # Migrations are additive: initialize() has already created any new
        # tables with CREATE TABLE IF NOT EXISTS, so an older database only
        # needs its recorded version bumped. A newer database is never touched.
        if found is not None and 0 < found < SCHEMA_VERSION:
            self.write(
                lambda conn: conn.execute(
                    "UPDATE meta SET value = ? WHERE key = 'schema_version'"
                    " AND CAST(value AS INTEGER) < ?",
                    (str(SCHEMA_VERSION), SCHEMA_VERSION),
                )
            )
            row = self.query_one("SELECT value FROM meta WHERE key = 'schema_version'")
            if row is not None and int(row["value"]) == SCHEMA_VERSION:
                return
        raise RuntimeError(
            f"database {self.path} has schema_version={found}, expected {SCHEMA_VERSION}"
        )

    # ------------------------------------------------------------- transactions

    def write(
        self,
        body: Callable[[sqlite3.Connection], T],
        *,
        immediate: bool = True,
    ) -> T:
        """Run ``body`` inside a write transaction, retrying on ``SQLITE_BUSY``."""

        def attempt() -> T:
            conn = self.connection()
            try:
                conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
            except BaseException:
                self._safe_rollback(conn)
                raise
            try:
                result = body(conn)
                conn.execute("COMMIT")
                return result
            except BaseException:
                self._safe_rollback(conn)
                raise

        return self._with_retry(attempt)

    def read(self, body: Callable[[sqlite3.Connection], T]) -> T:
        """Run ``body`` inside a deferred (read) transaction with a stable snapshot."""

        def attempt() -> T:
            conn = self.connection()
            try:
                conn.execute("BEGIN")
            except BaseException:
                self._safe_rollback(conn)
                raise
            try:
                result = body(conn)
                conn.execute("COMMIT")
                return result
            except BaseException:
                self._safe_rollback(conn)
                raise

        return self._with_retry(attempt)

    @staticmethod
    def _safe_rollback(conn: sqlite3.Connection) -> None:
        try:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
        except sqlite3.Error:  # pragma: no cover - rollback on a dead connection
            pass

    # ------------------------------------------------------------------ helpers

    def _with_retry(self, fn: Callable[[], T]) -> T:
        delay = self.retry_base_s
        last: Exception | None = None
        for i in range(self.max_retries + 1):
            try:
                return fn()
            except sqlite3.OperationalError as exc:
                last = exc
                if not _is_busy(exc) or i == self.max_retries:
                    raise
                time.sleep(delay * (0.5 + random.random()))
                delay = min(delay * 2.0, self.retry_cap_s)
        raise AssertionError("unreachable") from last  # pragma: no cover

    def query(self, sql: str, params: tuple | dict = ()) -> list[sqlite3.Row]:
        return self.read(lambda c: c.execute(sql, params).fetchall())

    def query_one(self, sql: str, params: tuple | dict = ()) -> sqlite3.Row | None:
        return self.read(lambda c: c.execute(sql, params).fetchone())

    def execute(self, sql: str, params: tuple | dict = ()) -> sqlite3.Cursor:
        return self.write(lambda c: c.execute(sql, params))

    def checkpoint(self) -> None:
        """Best-effort WAL checkpoint; never blocks the caller for long."""
        try:
            self.connection().execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        except sqlite3.Error:
            pass

    def close(self) -> None:
        self._closed = True
        with self._all_lock:
            conns, self._all_conns = self._all_conns, []
        for conn in conns:
            try:
                conn.close()
            except sqlite3.Error:  # pragma: no cover
                pass


def _is_busy(exc: sqlite3.OperationalError) -> bool:
    text = str(exc).lower()
    return "locked" in text or "busy" in text or "database is locked" in text


def _schema_statements() -> list[str]:
    """Split ``SCHEMA`` into executable statements.

    ``executescript`` is deliberately avoided: it commits any pending
    transaction before running, which would silently break the surrounding
    ``BEGIN IMMEDIATE`` managed by :meth:`Database.write`.
    """
    return [part.strip() for part in SCHEMA.split(";") if part.strip()]
