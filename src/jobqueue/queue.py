"""JobQueue: production-grade SQLite-backed queue.

Consistency design
------------------
- enqueue: one ``BEGIN IMMEDIATE`` transaction. Idempotency is guaranteed by a
  UNIQUE index on ``idempotency_key`` plus an INSERT-first pattern; the
  non-atomic "query then insert" path is never the only guarantee.
- claim: candidate SELECT and running UPDATE share one ``BEGIN IMMEDIATE``
  transaction, which serializes concurrent claimers inside the DB, so a job can
  never be handed to two workers.
- ack/fail: conditional UPDATEs re-verify ownership, state and lease in the
  WHERE clause (one atomic statement). Failures raise stable domain exceptions.
- requeue_expired: one transaction; every candidate is moved with a guarded
  conditional UPDATE so a concurrent recovery run can never count it twice.
- stats: one ``GROUP BY`` query on a single connection = one consistent view.

Times are UTC (see clock.py). No process-level Python lock is used to fake
database transactionality, and there is no busy-wait.
"""

import datetime
import json
import sqlite3
import uuid

from .clock import Clock
from .models import (
    InvalidJobState,
    Job,
    JobNotFound,
    LeaseExpired,
    LeaseOwnershipError,
)
from .storage import Storage

MAX_BACKOFF_SECONDS = 60
MAX_ERROR_LENGTH = 2000

_INSERT_SQL = (
    "INSERT INTO jobs (id, payload, status, idempotency_key, attempts, "
    "max_attempts, available_at, lease_owner, lease_expires_at, last_error, "
    "created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)"
)


def _safe_error(error):
    """Convert anything (including exceptions/tracebacks) to a safe string."""
    try:
        if isinstance(error, str):
            msg = error
        elif isinstance(error, BaseException):
            msg = f"{type(error).__name__}: {error}"
        else:
            msg = str(error)
    except Exception:
        msg = "<unrepresentable error>"
    msg = msg.strip()
    if len(msg) > MAX_ERROR_LENGTH:
        msg = msg[:MAX_ERROR_LENGTH] + "...(truncated)"
    return msg


def _backoff_seconds(attempt_after_increment):
    """Exponential backoff: 1, 2, 4, 8 ... capped at 60 seconds."""
    return min(2 ** (attempt_after_increment - 1), MAX_BACKOFF_SECONDS)


class JobQueue:
    def __init__(self, db_path, clock=None):
        self._clock = clock or Clock()
        self._storage = Storage(db_path)

    def close(self):
        self._storage.close()

    # ------------------------------------------------------------------ enqueue
    def enqueue(self, payload, idempotency_key=None, max_attempts=3):
        try:
            payload_json = json.dumps(payload)
        except TypeError:
            raise TypeError("payload must be JSON-serializable") from None
        self._validate_max_attempts(max_attempts)

        now = self._clock.now()
        now_iso = self._clock.format(now)
        job_id = uuid.uuid4().hex
        values = (
            job_id, payload_json, "pending", idempotency_key, 0, max_attempts,
            now_iso, None, None, None, now_iso, now_iso,
        )
        with self._storage.transaction() as conn:
            if idempotency_key is not None:
                try:
                    conn.execute(_INSERT_SQL, values)
                except sqlite3.IntegrityError:
                    row = conn.execute(
                        "SELECT id FROM jobs WHERE idempotency_key=?",
                        (idempotency_key,),
                    ).fetchone()
                    if row is None:
                        raise
                    return row["id"]
                return job_id
            conn.execute(_INSERT_SQL, values)
            return job_id

    # ------------------------------------------------------------------- claim
    def claim(self, worker_id, lease_seconds=30):
        """Legacy callers must keep owner IDs unique across process incarnations."""
        return self._claim(worker_id, lease_seconds, None)

    def claim_with_lease(self, worker_id, lease_seconds=30):
        """Require the returned token for all acknowledgements of this attempt."""
        return self._claim(worker_id, lease_seconds, uuid.uuid4().hex)

    def _claim(self, worker_id, lease_seconds, token):
        self._validate_worker_id(worker_id)
        self._validate_lease_seconds(lease_seconds)
        with self._storage.transaction() as conn:
            now = self._clock.now()
            now_iso = self._clock.format(now)
            expires_iso = self._clock.format(
                now + datetime.timedelta(seconds=lease_seconds)
            )
            row = conn.execute(
                "SELECT id FROM jobs WHERE status='pending' AND available_at<=? "
                "ORDER BY available_at, created_at, id LIMIT 1",
                (now_iso,),
            ).fetchone()
            if row is None:
                return None
            cur = conn.execute(
                "UPDATE jobs SET status='running', lease_owner=?, lease_token=?, "
                "lease_expires_at=?, updated_at=? WHERE id=? AND status='pending' "
                "AND available_at<=?",
                (worker_id, token, expires_iso, now_iso, row["id"], now_iso),
            )
            if cur.rowcount != 1:
                return None
            job_row = conn.execute(
                "SELECT * FROM jobs WHERE id=?", (row["id"],)
            ).fetchone()
            return self._job_from_row(job_row)

    # --------------------------------------------------------------------- ack
    def ack(self, job_id, worker_id, *, lease_token=None):
        with self._storage.transaction() as conn:
            now_iso = self._clock.now_iso()
            cur = conn.execute(
                "UPDATE jobs SET status='succeeded', lease_owner=NULL, lease_token=NULL, "
                "lease_expires_at=NULL, updated_at=? WHERE id=? AND lease_owner=? AND lease_token IS ? "
                "AND status='running' AND lease_expires_at>?",
                (now_iso, job_id, worker_id, lease_token, now_iso),
            )
            if cur.rowcount == 1:
                return
            self._raise_claim_error(conn, job_id, worker_id, lease_token, now_iso)

    # --------------------------------------------------------------------- fail
    def fail(self, job_id, worker_id, error, *, lease_token=None):
        error_str = _safe_error(error)
        with self._storage.transaction() as conn:
            now = self._clock.now()
            now_iso = self._clock.format(now)
            cur = conn.execute(
                "UPDATE jobs SET attempts=attempts+1, last_error=?, updated_at=? "
                "WHERE id=? AND lease_owner=? AND lease_token IS ? AND status='running' "
                "AND lease_expires_at>?",
                (error_str, now_iso, job_id, worker_id, lease_token, now_iso),
            )
            if cur.rowcount != 1:
                self._raise_claim_error(conn, job_id, worker_id, lease_token, now_iso)
                return
            row = conn.execute(
                "SELECT attempts, max_attempts FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            attempts = row["attempts"]
            max_attempts = row["max_attempts"]
            if attempts >= max_attempts:
                conn.execute(
                    "UPDATE jobs SET status='dead', lease_owner=NULL, lease_token=NULL, "
                    "lease_expires_at=NULL, last_error=?, updated_at=? WHERE id=?",
                    (error_str, now_iso, job_id),
                )
            else:
                available_at = self._clock.format(
                    now + datetime.timedelta(seconds=_backoff_seconds(attempts))
                )
                conn.execute(
                    "UPDATE jobs SET status='pending', lease_owner=NULL, lease_token=NULL, "
                    "lease_expires_at=NULL, available_at=?, last_error=?, "
                    "updated_at=? WHERE id=?",
                    (available_at, error_str, now_iso, job_id),
                )

    # ---------------------------------------------------------- crash recovery
    def requeue_expired(self):
        count = 0
        with self._storage.transaction() as conn:
            now = self._clock.now()
            now_iso = self._clock.format(now)
            rows = conn.execute(
                "SELECT id, attempts, max_attempts, lease_owner FROM jobs "
                "WHERE status='running' AND lease_expires_at IS NOT NULL "
                "AND lease_expires_at<=?",
                (now_iso,),
            ).fetchall()
            for row in rows:
                new_attempts = row["attempts"] + 1
                if new_attempts >= row["max_attempts"]:
                    status = "dead"
                    available_at = None
                else:
                    status = "pending"
                    available_at = self._clock.format(
                        now + datetime.timedelta(seconds=_backoff_seconds(new_attempts))
                    )
                message = _safe_error(
                    f"lease expired; lease_owner={row['lease_owner']}"
                )
                cur = conn.execute(
                    "UPDATE jobs SET status=?, attempts=?, last_error=?, "
                    "lease_owner=NULL, lease_token=NULL, lease_expires_at=NULL, "
                    "available_at=COALESCE(?, available_at), updated_at=? "
                    "WHERE id=? AND status='running' AND lease_expires_at<=?",
                    (status, new_attempts, message, available_at, now_iso,
                     row["id"], now_iso),
                )
                if cur.rowcount == 1:
                    count += 1
        return count

    # ------------------------------------------------------------------- stats
    def stats(self):
        counts = {"pending": 0, "running": 0, "succeeded": 0, "dead": 0}
        with self._storage.read_connection() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) AS n FROM jobs GROUP BY status"
            ).fetchall()
            for row in rows:
                if row["status"] in counts:
                    counts[row["status"]] = row["n"]
        counts["total"] = sum(counts.values())
        return counts

    # ----------------------------------------------------------- reads / misc
    def get(self, job_id):
        with self._storage.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
        return self._job_from_row(row) if row is not None else None

    def list_jobs(self, status=None):
        with self._storage.read_connection() as conn:
            if status is None:
                rows = conn.execute(
                    "SELECT * FROM jobs ORDER BY created_at, id"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM jobs WHERE status=? ORDER BY created_at, id",
                    (status,),
                ).fetchall()
        return [self._job_from_row(r) for r in rows]

    def _job_from_row(self, row):
        return Job(
            id=row["id"],
            payload=json.loads(row["payload"]),
            status=row["status"],
            idempotency_key=row["idempotency_key"],
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            available_at=self._parse_dt(row["available_at"]),
            lease_owner=row["lease_owner"],
            lease_token=row["lease_token"],
            lease_expires_at=self._clock.parse(row["lease_expires_at"]),
            last_error=row["last_error"],
            created_at=self._parse_dt(row["created_at"]),
            updated_at=self._parse_dt(row["updated_at"]),
        )

    def _parse_dt(self, value):
        parsed = self._clock.parse(value)
        if parsed is None:
            raise ValueError(f"unparseable timestamp: {value!r}")
        return parsed

    # ------------------------------------------------------------ diagnostics
    def _raise_claim_error(self, conn, job_id, worker_id, lease_token, now_iso):
        row = conn.execute(
            "SELECT * FROM jobs WHERE id=?", (job_id,)
        ).fetchone()
        if row is None:
            raise JobNotFound(job_id)
        job = self._job_from_row(row)
        if job.status != "running":
            raise InvalidJobState(job_id, job.status, "running")
        if job.lease_owner != worker_id or job.lease_token != lease_token:
            raise LeaseOwnershipError(job_id, worker_id, job.lease_owner)
        if job.lease_expires_at is None or job.lease_expires_at <= self._parse_dt(now_iso):
            raise LeaseExpired(job_id, job.lease_expires_at)
        raise InvalidJobState(job_id, job.status, "running")

    @staticmethod
    def _validate_max_attempts(max_attempts):
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int):
            raise TypeError("max_attempts must be an integer")
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")

    @staticmethod
    def _validate_worker_id(worker_id):
        if worker_id is None or (isinstance(worker_id, str) and not worker_id.strip()):
            raise ValueError("worker_id must not be empty")
        if not isinstance(worker_id, str):
            raise TypeError("worker_id must be a string")

    @staticmethod
    def _validate_lease_seconds(lease_seconds):
        if isinstance(lease_seconds, bool) or not isinstance(lease_seconds, (int, float)):
            raise TypeError("lease_seconds must be a number")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
