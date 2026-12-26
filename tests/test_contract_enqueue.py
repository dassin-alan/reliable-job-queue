"""Contract tests: enqueue idempotency and validation (requirement 5.1)."""

import unittest

from tests.support import QueueTestCase, run_concurrently


class TestIdempotentConcurrentEnqueue(QueueTestCase):
    def test_50_concurrent_same_key_creates_one_job(self):
        key = "concurrent-key"

        def enq(i):
            return self.queue.enqueue({"i": i}, idempotency_key=key)

        results, errors = run_concurrently(enq, 50)
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 50)
        self.assertEqual(len(set(results)), 1, "all calls must return the same id")
        jobs = [j for j in self.queue.list_jobs() if j.idempotency_key == key]
        self.assertEqual(len(jobs), 1, "only one row may exist for the key")

    def test_existing_job_not_overwritten(self):
        first = self.queue.enqueue({"v": "original"}, idempotency_key="k")
        self.queue.enqueue({"v": "overwrite-attempt"}, idempotency_key="k", max_attempts=9)
        job = self.queue.get(first)
        self.assertEqual(job.payload, {"v": "original"})
        self.assertEqual(job.max_attempts, 3)
        again = self.queue.enqueue({"v": "x"}, idempotency_key="k")
        self.assertEqual(again, first)


class TestEnqueueValidation(QueueTestCase):
    def test_payload_must_be_json_serializable(self):
        with self.assertRaises(TypeError):
            self.queue.enqueue({"bad": {1, 2, 3}})

    def test_max_attempts_type_errors(self):
        with self.assertRaises(TypeError):
            self.queue.enqueue({"a": 1}, max_attempts="3")
        with self.assertRaises(TypeError):
            self.queue.enqueue({"a": 1}, max_attempts=2.5)
        with self.assertRaises(TypeError):
            self.queue.enqueue({"a": 1}, max_attempts=True)

    def test_max_attempts_value_errors(self):
        with self.assertRaises(ValueError):
            self.queue.enqueue({"a": 1}, max_attempts=0)
        with self.assertRaises(ValueError):
            self.queue.enqueue({"a": 1}, max_attempts=-1)

    def test_no_key_always_creates_new_job(self):
        a = self.queue.enqueue({"a": 1})
        b = self.queue.enqueue({"a": 1})
        self.assertNotEqual(a, b)


if __name__ == "__main__":
    unittest.main()
