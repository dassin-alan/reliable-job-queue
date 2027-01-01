import sqlite3
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from jobqueue import JobQueue, LeaseExpired, LeaseOwnershipError, Worker
from tests.support import FakeClock, run_concurrently


class SharedMemoryTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.queue = JobQueue(":memory:", clock=self.clock)
        self.addCleanup(self.queue.close)

    def test_parallel_enqueue_claim_ack_and_stats(self):
        q = self.queue
        keys, errors = run_concurrently(lambda i: q.enqueue({"i": i}), 16)
        self.assertFalse(errors)
        self.assertEqual(len(set(keys)), 16)

        def consume(i):
            owner = f"worker-{i}"
            job = q.claim_with_lease(owner)
            self.assertEqual(q.stats()["total"], 16)
            q.ack(job.id, owner, lease_token=job.lease_token)
            return job.id

        done, errors = run_concurrently(consume, 16)
        self.assertFalse(errors)
        self.assertCountEqual(done, keys)
        self.assertEqual(q.stats()["succeeded"], 16)

    def test_failure_recovery_and_stale_receipt(self):
        q = self.queue
        key = q.enqueue({})
        first = q.claim_with_lease("same")
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(q.fail, key, "same", "retry", lease_token=first.lease_token).result()
            self.clock.advance(1)
            second = pool.submit(q.claim_with_lease, "same", 2).result()
            self.clock.advance(2)
            recovered, errors = run_concurrently(lambda _: q.requeue_expired(), 5)
            self.assertFalse(errors)
            self.assertEqual(sum(recovered), 1)
            self.clock.advance(2)
            last = q.claim_with_lease("same")
            with self.assertRaises(LeaseOwnershipError):
                pool.submit(q.ack, key, "same", lease_token=second.lease_token).result()
            q.ack(key, "same", lease_token=last.lease_token)
            self.assertEqual(pool.submit(q.stats).result()["succeeded"], 1)

    def test_close_from_worker_is_idempotent_and_final(self):
        q = self.queue
        q.enqueue({})
        with ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(q.close).result()
        with self.assertRaises(sqlite3.ProgrammingError):
            q.stats()
        q.close()
        with self.assertRaises(sqlite3.ProgrammingError):
            q.enqueue({})

    def test_close_waits_for_an_active_read_or_transaction(self):
        for method in ("read_connection", "transaction"):
            with self.subTest(method=method), ThreadPoolExecutor(max_workers=1) as pool:
                queue = JobQueue(":memory:")
                self.addCleanup(queue.close)
                started = threading.Event()

                def close():
                    started.set()
                    queue.close()

                with getattr(queue._storage, method)() as conn:
                    closing = pool.submit(close)
                    self.assertTrue(started.wait(5))
                    with self.assertRaises(TimeoutError):
                        closing.result(timeout=0.1)
                    self.assertEqual(conn.execute("SELECT 1").fetchone()[0], 1)
                closing.result(timeout=5)
                with self.assertRaises(sqlite3.ProgrammingError):
                    queue.stats()

    def test_lease_expiry_does_not_cancel_a_handler_or_undo_its_effect(self):
        q = self.queue
        key = q.enqueue({})
        effects = []

        def slow(job):
            self.clock.advance(30)
            effects.append(job.id)

        with ThreadPoolExecutor(max_workers=1) as pool:
            with self.assertRaises(LeaseExpired):
                pool.submit(Worker(q, "late", slow).run_once).result()
        self.assertEqual(q.requeue_expired(), 1)
        self.clock.advance(1)
        self.assertTrue(Worker(q, "next", lambda job: effects.append(job.id)).run_once())
        self.assertEqual(effects, [key, key])
        self.assertEqual(q.stats()["succeeded"], 1)
