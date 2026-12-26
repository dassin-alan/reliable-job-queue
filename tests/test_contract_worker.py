"""Contract tests: Worker behaviour (5.6)."""

import threading
import unittest

from tests.support import QueueTestCase

from jobqueue import Worker  # noqa: E402


class TestWorker(QueueTestCase):
    def test_handler_success_acks(self):
        job_id = self.queue.enqueue({"job": 1})
        worker = Worker(self.queue, "w1", lambda job: None)
        self.assertTrue(worker.run_once())
        self.assertEqual(self.queue.get(job_id).status, "succeeded")

    def test_handler_failure_retries(self):
        job_id = self.queue.enqueue({"job": 1}, max_attempts=3)

        def handler(job):
            raise RuntimeError("handler exploded")

        worker = Worker(self.queue, "w1", handler)
        self.assertTrue(worker.run_once())
        job = self.queue.get(job_id)
        self.assertEqual(job.status, "pending")
        self.assertEqual(job.attempts, 1)
        self.assertIn("handler exploded", job.last_error)

    def test_no_jobs_returns_false(self):
        worker = Worker(self.queue, "w1", lambda job: None)
        self.assertFalse(worker.run_once())

    def test_handler_exception_does_not_break_worker(self):
        job1 = self.queue.enqueue({"job": 1}, max_attempts=3)
        job2 = self.queue.enqueue({"job": 2})

        def handler(job):
            if job.id == job1:
                raise ValueError("dies")

        worker = Worker(self.queue, "w1", handler)
        self.assertTrue(worker.run_once())
        self.assertTrue(worker.run_once())
        self.assertEqual(self.queue.get(job1).status, "pending")
        self.assertEqual(self.queue.get(job2).status, "succeeded")

    def test_handler_runs_outside_db_transaction(self):
        # Two jobs: the handler claims one and blocks. While it is blocked, the
        # main thread must be able to claim and ack the other job without any
        # "database is locked" error, proving the handler holds no DB lock.
        self.queue.enqueue({"a": 1})
        self.queue.enqueue({"b": 2})
        handler_started = threading.Event()
        release = threading.Event()
        handler_job = {}

        def slow_handler(job):
            handler_job["id"] = job.id
            handler_started.set()
            release.wait(10)

        worker = Worker(self.queue, "w1", slow_handler)
        t = threading.Thread(target=worker.run_once)
        t.start()
        self.assertTrue(handler_started.wait(10), "handler did not start")

        other = self.queue.claim("w2")
        self.assertIsNotNone(other, "claim blocked by running handler")
        self.assertNotEqual(other.id, handler_job["id"])
        self.queue.ack(other.id, "w2")
        self.queue.enqueue({"c": 3})
        stats = self.service.stats()
        self.assertEqual(stats["total"], 3)

        release.set()
        t.join(10)
        self.assertFalse(t.is_alive(), "worker thread did not finish")
        self.assertEqual(self.queue.get(other.id).status, "succeeded")
        # Once released, the worker acks its own job.
        self.assertEqual(self.queue.get(handler_job["id"]).status, "succeeded")


if __name__ == "__main__":
    unittest.main()
