"""Basic queue tests (baseline).

These tests exercise the happy paths and must pass on the initial (defective)
implementation. Concurrency / correctness tests are added together with the
production fix.
"""

import json
import os
import shutil
import tempfile
import unittest

import sys


from jobqueue import JobQueue, QueueService  # noqa: E402


class QueueTestCase(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.mkdtemp(prefix="jobqueue_basic_")
        self.db_path = os.path.join(self._tmpdir, "queue.db")
        self.queue = JobQueue(self.db_path)
        self.service = QueueService(self.queue)

    def tearDown(self):
        try:
            self.queue.close()
        except Exception:
            pass
        shutil.rmtree(self._tmpdir, ignore_errors=True)

    def _wait_status(self, job_id, status, attempts=50):
        for _ in range(attempts):
            job = self.queue.get(job_id)
            if job is not None and job.status == status:
                return job
            self._sleep()
        return self.queue.get(job_id)

    def _sleep(self):
        import time

        time.sleep(0.05)


class TestEnqueueGetList(QueueTestCase):
    def test_enqueue_creates_pending_job(self):
        job_id = self.queue.enqueue({"kind": "email"}, max_attempts=2)
        job = self.queue.get(job_id)
        self.assertIsNotNone(job)
        self.assertEqual(job.status, "pending")
        self.assertEqual(job.payload, {"kind": "email"})
        self.assertEqual(job.attempts, 0)
        self.assertEqual(job.max_attempts, 2)

    def test_get_returns_none_for_missing(self):
        self.assertIsNone(self.queue.get("does-not-exist"))

    def test_enqueue_same_key_returns_same_id(self):
        first = self.queue.enqueue({"a": 1}, idempotency_key="k1")
        second = self.queue.enqueue({"a": 2}, idempotency_key="k1")
        self.assertEqual(first, second)

    def test_enqueue_without_key_creates_new_job(self):
        first = self.queue.enqueue({"a": 1})
        second = self.queue.enqueue({"a": 1})
        self.assertNotEqual(first, second)

    def test_list_jobs_by_status(self):
        ids = [self.queue.enqueue({"n": i}) for i in range(3)]
        self.assertEqual(len(self.queue.list_jobs(status="pending")), 3)
        self.assertEqual(len(self.queue.list_jobs(status="succeeded")), 0)
        self.assertEqual(len(self.queue.list_jobs()), 3)
        for job_id in ids:
            self.assertIsNotNone(self.queue.get(job_id))


class TestClaimAck(QueueTestCase):
    def test_claim_returns_job_and_marks_running(self):
        job_id = self.queue.enqueue({"x": 1})
        job = self.queue.claim("worker-a")
        self.assertIsNotNone(job)
        self.assertEqual(job.id, job_id)
        stored = self.queue.get(job_id)
        self.assertEqual(stored.status, "running")
        self.assertEqual(stored.lease_owner, "worker-a")

    def test_claim_empty_queue_returns_none(self):
        self.assertIsNone(self.queue.claim("worker-a"))

    def test_ack_marks_succeeded(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("worker-a")
        self.queue.ack(job_id, "worker-a")
        self.assertEqual(self.queue.get(job_id).status, "succeeded")


class TestFail(QueueTestCase):
    def test_fail_increments_attempts_and_sets_error(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("worker-a")
        self.queue.fail(job_id, "worker-a", ValueError("boom"))
        job = self.queue.get(job_id)
        self.assertEqual(job.attempts, 1)
        self.assertIn("boom", job.last_error)
        self.assertEqual(job.status, "pending")

    def test_fail_eventually_reaches_dead(self):
        import sqlite3

        job_id = self.queue.enqueue({"x": 1}, max_attempts=2)
        raw = sqlite3.connect(self.db_path)
        for _ in range(10):
            job = self.queue.get(job_id)
            if job.status == "dead":
                break
            if job.status == "pending":
                # Make the job claimable again without waiting for backoff:
                # reset available_at to the (past) creation time in the exact
                # format this queue stores timestamps in.
                raw.execute(
                    "UPDATE jobs SET available_at=created_at WHERE id=?", (job_id,)
                )
                raw.commit()
                self.queue.claim("worker-a")
            self.queue.fail(job_id, "worker-a", RuntimeError("nope"))
        raw.close()
        self.assertEqual(self.queue.get(job_id).status, "dead")


class TestStats(QueueTestCase):
    def test_stats_shape(self):
        self.queue.enqueue({"a": 1})
        self.queue.enqueue({"b": 2})
        stats = self.service.stats()
        self.assertTrue({"pending", "running", "succeeded", "dead"} <= set(stats))
        four = sum(stats[k] for k in ("pending", "running", "succeeded", "dead"))
        if "total" in stats:
            self.assertEqual(stats["total"], four)
        self.assertEqual(stats["pending"], 2)


if __name__ == "__main__":
    unittest.main()
