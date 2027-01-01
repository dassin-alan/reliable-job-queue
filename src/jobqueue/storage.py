"""Storage layer: SQLite connection lifecycle and transaction handling.

Connection lifecycle
--------------------
- Every queue operation opens a fresh ``sqlite3`` connection and closes it when
  the operation finishes. No connection is shared across threads for
  file-backed databases, so there is no cross-thread state and no global
  process lock is needed.
- ``:memory:`` databases cannot be shared across connections, so as a special
  case a single connection guarded by a re-entrant lock is used.
- Every connection enables foreign keys, a busy timeout and WAL journal mode.

Transactions
------------
- Write operations run inside an explicit ``BEGIN IMMEDIATE`` transaction.
  ``BEGIN IMMEDIATE`` takes the RESERVED lock up front, so any "select the
  candidate then mutate it" sequence is a single serialized consistency
  boundary: two writers can never interleave inside one transaction.
- ``PRAGMA busy_timeout`` lets SQLite wait (bounded) while another writer holds
  the lock. Lock conflicts that still surface (SQLITE_BUSY / SQLITE_LOCKED)
  are retried a bounded number of times; any other error is re-raised
  immediately. There is no busy-wait and no unbounded loop.
"""

import os
import sqlite3
import threading
import time
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    status TEXT NOT NULL,
    idempotency_key TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    available_at TEXT NOT NULL,
    lease_owner TEXT,
    lease_token TEXT,
    lease_expires_at TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency ON jobs(idempotency_key);
CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs(status, available_at, created_at, id);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
"""

BUSY_TIMEOUT_MS = 5000
MAX_LOCK_RETRIES = 3


def _is_lock_conflict(exc):
    if isinstance(exc, sqlite3.OperationalError):
        message = str(exc).lower()
        return "locked" in message or "busy" in message
    return False


class Storage:
    def __init__(self, db_path):
        self._db_path = db_path
        self._memory_lock = threading.RLock() if db_path == ":memory:" else None
        if self._memory_lock is not None:
            self._mem_conn = self._connect()
            self._mem_conn.executescript(SCHEMA)
        else:
            parent = os.path.dirname(os.path.abspath(db_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            conn = self._connect()
            try:
                conn.executescript(SCHEMA)
                # Serialize upgrades when several workers open an existing database.
                with self._write_txn(conn):
                    columns = {row["name"] for row in conn.execute("PRAGMA table_info(jobs)")}
                    if "lease_token" not in columns:
                        conn.execute("ALTER TABLE jobs ADD COLUMN lease_token TEXT")
            finally:
                conn.close()

    def _connect(self):
        conn = sqlite3.connect(
            self._db_path,
            timeout=BUSY_TIMEOUT_MS / 1000.0,
            isolation_level=None,
            # Only the shared in-memory connection is serialized by the instance lock.
            check_same_thread=self._memory_lock is None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        if self._db_path != ":memory:":
            conn.execute("PRAGMA journal_mode=WAL")
        return conn

    @contextmanager
    def transaction(self):
        """Yield a connection inside a single BEGIN IMMEDIATE transaction."""
        if self._memory_lock is not None:
            with self._memory_lock:
                with self._write_txn(self._mem_conn):
                    yield self._mem_conn
            return
        conn = self._connect()
        try:
            with self._write_txn(conn):
                yield conn
        finally:
            conn.close()

    @contextmanager
    def read_connection(self):
        """Yield a fresh connection for a (single-snapshot) read."""
        if self._memory_lock is not None:
            with self._memory_lock:
                yield self._mem_conn
            return
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def _write_txn(self, conn):
        self._begin_immediate(conn)
        try:
            yield
        except BaseException:
            conn.rollback()
            raise
        else:
            conn.commit()

    def _begin_immediate(self, conn):
        for attempt in range(MAX_LOCK_RETRIES + 1):
            try:
                conn.execute("BEGIN IMMEDIATE")
                return
            except sqlite3.OperationalError as exc:
                if not _is_lock_conflict(exc):
                    raise
                if attempt >= MAX_LOCK_RETRIES:
                    raise
                time.sleep(0.02 * (attempt + 1))

    def close(self):
        if self._memory_lock is not None:
            # Wait for the current reader or writer. sqlite3.close() is idempotent.
            with self._memory_lock:
                self._mem_conn.close()
