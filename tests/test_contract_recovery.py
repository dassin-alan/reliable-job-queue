"""Contract tests: database recovery across reopen (5.8)."""

import datetime
import os
import sqlite3
import unittest

from tests.support import QueueTestCase

from jobqueue import JobQueue  # noqa: E402


class TestDbRecovery(QueueTestCase):
    def test_jobs_survive_reopen(self):
        payload = {"nested": {"a": [1, 2, 3]}, "b": "x"}
        job_id = self.queue.enqueue(payload)
        self.queue.close()
        reopened = JobQueue(self.db_path, clock=self.clock)
        try:
            job = reopened.get(job_id)
            self.assertIsNotNone(job)
            self.assertEqual(job.payload, payload)
            self.assertEqual(job.status, "pending")
        finally:
            reopened.close()

    def test_running_lease_survives_reopen(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("worker-A", lease_seconds=30)
        self.queue.close()
        reopened = JobQueue(self.db_path, clock=self.clock)
        try:
            job = reopened.get(job_id)
            self.assertEqual(job.status, "running")
            self.assertEqual(job.lease_owner, "worker-A")
            self.assertEqual(job.available_at, self.clock.now())
            self.assertEqual(
                job.lease_expires_at,
                self.clock.now() + datetime.timedelta(seconds=30),
            )
            self.assertIsNotNone(job.available_at.tzinfo, "times must be timezone-aware")
        finally:
            reopened.close()

    def test_parent_directory_auto_created(self):
        nested = os.path.join(self._tmpdir, "a", "b", "c", "queue.db")
        q = JobQueue(nested, clock=self.clock)
        try:
            q.enqueue({"x": 1})
            self.assertTrue(os.path.isdir(os.path.dirname(nested)))
        finally:
            q.close()

    def test_database_readable_externally_after_wal_init(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.close()
        raw = sqlite3.connect(self.db_path)
        row = raw.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
        raw.close()
        self.assertEqual(row[0], "pending")

    def test_reopen_initialization_does_not_corrupt(self):
        self.queue.enqueue({"x": 1})
        self.queue.close()
        reopened = JobQueue(self.db_path, clock=self.clock)
        try:
            reopened.enqueue({"y": 2})
            self.assertEqual(len(reopened.list_jobs()), 2)
        finally:
            reopened.close()


if __name__ == "__main__":
    unittest.main()
