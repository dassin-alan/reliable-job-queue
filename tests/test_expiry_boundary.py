from jobqueue import JobQueue, LeaseExpired, LeaseOwnershipError
from tests.support import QueueTestCase, run_concurrently


class TestExpiryBoundary(QueueTestCase):
    def test_one_recovery_at_exact_deadline(self):
        job_id = self.queue.enqueue({"id": 12})
        self.queue.claim("old", lease_seconds=30)
        self.clock.advance(29)
        self.assertEqual(self.queue.requeue_expired(), 0)
        with self.assertRaises(LeaseOwnershipError):
            self.queue.ack(job_id, "other")
        self.clock.advance(1)
        with self.assertRaises(LeaseExpired):
            self.queue.ack(job_id, "old")
        with self.assertRaises(LeaseExpired):
            self.queue.fail(job_id, "old", "late")
        self.assertEqual(self.queue.requeue_expired(), 1)
        self.assertEqual(self.queue.requeue_expired(), 0)
        self.assertEqual(self.queue.get(job_id).attempts, 1)
        self.assertIsNone(self.queue.claim("new"))
        self.clock.advance(30)
        self.assertEqual(self.queue.claim("new").id, job_id)

    def test_last_attempt_recovered_once(self):
        job_id = self.queue.enqueue({}, max_attempts=1)
        self.queue.claim("old", lease_seconds=30)
        self.clock.advance(30)
        results, errors = run_concurrently(lambda _: self.queue.requeue_expired(), 5)
        self.assertFalse(errors)
        self.assertEqual(sum(results), 1)
        self.assertEqual(self.queue.get(job_id).status, "dead")

    def test_memory_lifetime(self):
        q = JobQueue(":memory:", clock=self.clock)
        try:
            key = q.enqueue({}, idempotency_key="once")
            self.assertEqual(q.enqueue({}, idempotency_key="once"), key)
            self.assertEqual(q.claim("w").id, key)
            q.ack(key, "w")
            self.assertEqual(q.get(key).status, "succeeded")
        finally:
            q.close()

    def test_twenty_workers_drain_a_hundred_jobs(self):
        ids = {self.queue.enqueue({"i": i}) for i in range(100)}

        def drain(i):
            seen = []
            owner = f"worker-{i}"
            while (job := self.queue.claim(owner, lease_seconds=60)) is not None:
                seen.append(job.id)
                self.queue.ack(job.id, owner)
            return seen

        results, errors = run_concurrently(drain, 20)
        self.assertFalse(errors)
        seen = [key for group in results for key in group]
        self.assertEqual(len(seen), 100)
        self.assertEqual(set(seen), ids)
