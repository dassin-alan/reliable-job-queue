"""Contract tests: atomic claim (5.2) and lease/ownership (5.3)."""

import datetime
import threading
import unittest

from tests.support import QueueTestCase, run_concurrently

from jobqueue import InvalidJobState, JobNotFound, LeaseExpired, LeaseOwnershipError  # noqa: E402


class TestConcurrentClaim(QueueTestCase):
    def test_100_jobs_20_workers_no_duplicates_no_loss(self):
        job_ids = set()
        for i in range(100):
            job_ids.add(self.queue.enqueue({"n": i}))

        lock = threading.Lock()
        claimed = []

        def claim_loop(wid):
            local = []
            for _ in range(300):
                job = self.queue.claim(f"worker-{wid}")
                if job is None:
                    break
                local.append(job.id)
            with lock:
                claimed.extend(local)
            return len(local)

        results, errors = run_concurrently(claim_loop, 20)
        self.assertEqual(errors, [])
        self.assertEqual(len(claimed), 100, "every claimable job must be claimed")
        self.assertEqual(len(set(claimed)), 100, "no job may be claimed twice")
        self.assertTrue(set(claimed) <= job_ids, "claimed ids must come from the enqueued set")
        self.assertEqual(self.queue.stats()["pending"], 0)

    def test_claim_ordering_is_stable(self):
        self.clock.set(datetime.datetime(2026, 1, 1, 12, 0, 0, tzinfo=datetime.timezone.utc))
        ids = [self.queue.enqueue({"n": i}) for i in range(3)]
        claimed = [self.queue.claim("w").id for _ in range(3)]
        # Same available_at and created_at -> tie-break by id (deterministic).
        self.assertEqual(claimed, sorted(ids))

    def test_future_available_at_not_claimable(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("w")
        self.queue.fail(job_id, "w", ValueError("boom"))
        self.assertIsNone(self.queue.claim("w2"), "backoff job must not be claimable yet")
        self.clock.advance(1)
        self.assertIsNotNone(self.queue.claim("w2"))


class TestLeaseOwnership(QueueTestCase):
    def test_other_worker_cannot_ack(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("worker-A")
        with self.assertRaises(LeaseOwnershipError):
            self.queue.ack(job_id, "worker-B")

    def test_other_worker_cannot_fail(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("worker-A")
        with self.assertRaises(LeaseOwnershipError):
            self.queue.fail(job_id, "worker-B", "nope")

    def test_expired_lease_owner_cannot_ack(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("worker-A", lease_seconds=30)
        self.clock.advance(31)
        with self.assertRaises(LeaseExpired):
            self.queue.ack(job_id, "worker-A")

    def test_expired_lease_owner_cannot_fail(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("worker-A", lease_seconds=30)
        self.clock.advance(31)
        with self.assertRaises(LeaseExpired):
            self.queue.fail(job_id, "worker-A", "boom")

    def test_succeeded_cannot_be_acked_again(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("worker-A")
        self.queue.ack(job_id, "worker-A")
        with self.assertRaises(InvalidJobState):
            self.queue.ack(job_id, "worker-A")

    def test_fail_on_succeeded_job_raises(self):
        job_id = self.queue.enqueue({"x": 1})
        self.queue.claim("w")
        self.queue.ack(job_id, "w")
        with self.assertRaises(InvalidJobState):
            self.queue.fail(job_id, "w", "boom")

    def test_fail_on_pending_job_raises(self):
        job_id = self.queue.enqueue({"x": 1})
        with self.assertRaises(InvalidJobState):
            self.queue.fail(job_id, "w", "boom")

    def test_dead_cannot_be_claimed(self):
        job_id = self.queue.enqueue({"x": 1}, max_attempts=1)
        self.queue.claim("worker-A")
        self.queue.fail(job_id, "worker-A", ValueError("boom"))
        self.assertEqual(self.queue.get(job_id).status, "dead")
        self.assertIsNone(self.queue.claim("worker-B"))

    def test_ack_missing_job_raises_not_found(self):
        with self.assertRaises(JobNotFound):
            self.queue.ack("missing", "w")

    def test_fail_missing_job_raises_not_found(self):
        with self.assertRaises(JobNotFound):
            self.queue.fail("missing", "w", "x")

    def test_claim_argument_validation(self):
        with self.assertRaises(ValueError):
            self.queue.claim("")
        with self.assertRaises(ValueError):
            self.queue.claim("   ")
        with self.assertRaises(TypeError):
            self.queue.claim(123)
        with self.assertRaises(ValueError):
            self.queue.claim("w", lease_seconds=0)
        with self.assertRaises(ValueError):
            self.queue.claim("w", lease_seconds=-5)
        with self.assertRaises(TypeError):
            self.queue.claim("w", lease_seconds="30")


if __name__ == "__main__":
    unittest.main()
