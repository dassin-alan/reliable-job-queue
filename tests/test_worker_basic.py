"""Basic Worker tests (baseline). Must pass on the initial implementation."""

import json
import os
import shutil
import tempfile
import unittest

import sys


from jobqueue import JobQueue, Worker  # noqa: E402


class WorkerTestCase(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.mkdtemp(prefix="jobqueue_worker_")
        self.db_path = os.path.join(self._tmpdir, "queue.db")
        self.queue = JobQueue(self.db_path)

    def tearDown(self):
        try:
            self.queue.close()
        except Exception:
            pass
        shutil.rmtree(self._tmpdir, ignore_errors=True)


class TestWorker(WorkerTestCase):
    def test_run_once_acks_on_success(self):
        job_id = self.queue.enqueue({"job": 1})
        seen = []

        def handler(job):
            seen.append(job.payload)

        worker = Worker(self.queue, "w1", handler)
        self.assertTrue(worker.run_once())
        job = self.queue.get(job_id)
        self.assertEqual(job.status, "succeeded")
        self.assertEqual(seen, [{"job": 1}])

    def test_run_once_fails_on_handler_error(self):
        job_id = self.queue.enqueue({"job": 1})

        def bad_handler(job):
            raise RuntimeError("handler exploded")

        worker = Worker(self.queue, "w1", bad_handler)
        self.assertTrue(worker.run_once())
        job = self.queue.get(job_id)
        self.assertEqual(job.attempts, 1)
        self.assertIn("handler exploded", job.last_error)

    def test_run_once_returns_false_when_empty(self):
        worker = Worker(self.queue, "w1", lambda job: None)
        self.assertFalse(worker.run_once())

    def test_handler_error_does_not_break_worker(self):
        self.queue.enqueue({"job": 1}, max_attempts=1)
        self.queue.enqueue({"job": 2})

        calls = []

        def handler(job):
            calls.append(job.payload)
            if job.payload == {"job": 1}:
                raise ValueError("first job dies")

        worker = Worker(self.queue, "w1", handler)
        self.assertTrue(worker.run_once())
        self.assertTrue(worker.run_once())
        self.assertEqual(sorted(str(c) for c in calls), sorted(str(c) for c in [{"job": 1}, {"job": 2}]))


if __name__ == "__main__":
    unittest.main()
