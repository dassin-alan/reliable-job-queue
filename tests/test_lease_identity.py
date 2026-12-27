import sqlite3
from contextlib import contextmanager
from unittest.mock import patch
from tests.support import QueueTestCase
from jobqueue import JobQueue, LeaseExpired, LeaseOwnershipError, Worker


class LeaseIdentity(QueueTestCase):
    def test_reused_id_cannot_complete_or_fail_later_lease(self):
        key = self.queue.enqueue({'i': 1})
        first = self.queue.claim_with_lease('same', lease_seconds=2)
        self.clock.advance(2)
        self.assertEqual(self.queue.requeue_expired(), 1)
        self.clock.advance(1)
        second = self.queue.claim_with_lease('same')
        self.assertNotEqual(first.lease_token, second.lease_token)
        for token in (first.lease_token, None, ''):
            with self.assertRaises(LeaseOwnershipError):
                self.queue.ack(key, 'same', lease_token=token)
            with self.assertRaises(LeaseOwnershipError):
                self.queue.fail(key, 'same', 'old', lease_token=token)
            self.assertEqual(self.queue.get(key), second)
        self.queue.ack(key, 'same', lease_token=second.lease_token)
        self.assertIsNone(self.queue.get(key).lease_token)
        self.assertEqual(self.queue.get(key).status, 'succeeded')

    def test_handler_gets_strong_lease_and_failure_clears_it(self):
        key = self.queue.enqueue({})
        seen = []
        def crash(job):
            seen.append(job.lease_token)
            raise RuntimeError('temporary')
        Worker(self.queue, 'worker', crash).run_once()
        self.assertTrue(seen[0])
        job = self.queue.get(key)
        self.assertIsNone(job.lease_token)
        self.assertEqual((job.status, job.attempts), ('pending', 1))

    def test_ack_uses_time_after_writer_lock(self):
        key = self.queue.enqueue({})
        self.queue.claim('slow', lease_seconds=2)
        real = self.queue._storage.transaction
        @contextmanager
        def waited():
            with real() as conn:
                self.clock.advance(2)
                yield conn
        with patch.object(self.queue._storage, 'transaction', waited):
            with self.assertRaises(LeaseExpired):
                self.queue.ack(key, 'slow')
        self.assertEqual(self.queue.requeue_expired(), 1)

    def test_upgrade_existing_database_twice(self):
        db = self.queue._storage._db_path
        key = self.queue.enqueue({'v': 1})
        self.queue.claim('old')
        with sqlite3.connect(db) as conn:
            if 'lease_token' in [r[1] for r in conn.execute('PRAGMA table_info(jobs)')]:
                conn.execute('ALTER TABLE jobs DROP COLUMN lease_token')
        conn.close()
        for _ in range(2):
            upgraded = JobQueue(db, clock=self.clock)
            self.assertIsNone(upgraded.get(key).lease_token)
            upgraded.close()
        self.queue.ack(key, 'old')
