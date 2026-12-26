"""Contract tests: retry/backoff (5.4) and crash recovery (5.5).

All timing is controlled through the injectable FakeClock, so no real
60-second waits are ever needed.
"""

import datetime
import unittest

from tests.support import QueueTestCase, run_concurrently


class TestRetryBackoff(QueueTestCase):
    def test_attempts_and_exponential_backoff(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=5)
        self.queue.claim("w1")
        for fail_no, expected_delay in [(1, 1), (2, 2), (3, 4), (4, 8)]:
            self.queue.fail(job_id, "w1", ValueError("boom"))
            job = self.queue.get(job_id)
            self.assertEqual(job.attempts, fail_no)
            self.assertEqual(job.status, "pending")
            self.assertEqual(
                job.available_at,
                self.clock.now() + datetime.timedelta(seconds=expected_delay),
                f"backoff after failure {fail_no} must be {expected_delay}s",
            )
            self.clock.advance(expected_delay)
            self.assertIsNotNone(self.queue.claim("w1"))

    def test_backoff_capped_at_60_seconds(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=20)
        self.queue.claim("w1")
        fail_times = []
        for _ in range(7):
            self.queue.fail(job_id, "w1", ValueError("boom"))
            fail_times.append(self.clock.now())
            self.clock.advance(61)
            self.queue.claim("w1")
        job = self.queue.get(job_id)
        self.assertEqual(job.attempts, 7)
        # failure 7: 2**(7-1) = 64 -> capped at 60
        self.assertEqual(job.available_at, fail_times[-1] + datetime.timedelta(seconds=60))

    def test_max_attempts_reaches_dead_and_not_claimable(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=3)
        self.queue.claim("w1")
        for expected in (1, 2):
            self.queue.fail(job_id, "w1", ValueError("boom"))
            self.assertEqual(self.queue.get(job_id).attempts, expected)
            self.clock.advance(10)
            self.queue.claim("w1")
        self.queue.fail(job_id, "w1", ValueError("final"))
        job = self.queue.get(job_id)
        self.assertEqual(job.status, "dead")
        self.assertEqual(job.attempts, 3)
        self.assertIsNone(self.queue.claim("w2"), "dead jobs must not be claimable")

    def test_error_converted_to_safe_string(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("w1")
        self.queue.fail(job_id, "w1", ValueError("boom detail"))
        self.assertEqual(
            self.queue.get(job_id).last_error, "ValueError: boom detail"
        )
        self.clock.advance(10)
        self.queue.claim("w1")
        self.queue.fail(job_id, "w1", {"weird": "payload"})
        self.assertEqual(self.queue.get(job_id).last_error, "{'weird': 'payload'}")

    def test_lease_fields_cleared_after_retry(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=3)
        self.queue.claim("w1")
        self.queue.fail(job_id, "w1", "boom")
        job = self.queue.get(job_id)
        self.assertIsNone(job.lease_owner)
        self.assertIsNone(job.lease_expires_at)


class TestCrashRecovery(QueueTestCase):
    def test_expired_lease_back_to_pending_with_backoff(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=3)
        self.queue.claim("worker-A", lease_seconds=30)
        self.clock.advance(31)
        count = self.service.requeue_expired()
        self.assertEqual(count, 1)
        job = self.queue.get(job_id)
        self.assertEqual(job.status, "pending")
        self.assertEqual(job.attempts, 1)
        self.assertIn("lease expired", job.last_error)
        self.assertIsNone(job.lease_owner)
        self.assertIsNone(job.lease_expires_at)
        self.assertEqual(job.available_at, self.clock.now() + datetime.timedelta(seconds=1))

    def test_expired_exceeding_max_goes_dead(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=1)
        self.queue.claim("worker-A")
        self.clock.advance(31)
        count = self.service.requeue_expired()
        self.assertEqual(count, 1)
        job = self.queue.get(job_id)
        self.assertEqual(job.status, "dead")
        self.assertEqual(job.attempts, 1)

    def test_not_expired_jobs_untouched(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=3)
        self.queue.claim("worker-A", lease_seconds=30)
        count = self.service.requeue_expired()
        self.assertEqual(count, 0)
        job = self.queue.get(job_id)
        self.assertEqual(job.status, "running")
        self.assertEqual(job.attempts, 0)

    def test_concurrent_requeue_counts_once(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=3)
        self.queue.claim("worker-A")
        self.clock.advance(31)
        results, errors = run_concurrently(lambda i: self.service.requeue_expired(), 2)
        self.assertEqual(errors, [])
        self.assertEqual(sorted(results), [0, 1], "job must be counted exactly once")
        job = self.queue.get(job_id)
        self.assertEqual(job.attempts, 1)
        self.assertEqual(job.status, "pending")

    def test_recovery_backoff_applies_to_subsequent_failures(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=5)
        self.queue.claim("worker-A")
        self.clock.advance(31)
        self.service.requeue_expired()
        self.assertEqual(self.queue.get(job_id).attempts, 1)
        self.clock.advance(1)
        self.queue.claim("w2")
        self.queue.fail(job_id, "w2", "boom")
        self.assertEqual(self.queue.get(job_id).attempts, 2)
        self.assertEqual(
            self.queue.get(job_id).available_at,
            self.clock.now() + datetime.timedelta(seconds=2),
        )


if __name__ == "__main__":
    unittest.main()
