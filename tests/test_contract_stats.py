"""Contract tests: consistent stats (5.7)."""

import threading
import unittest

from tests.support import QueueTestCase, run_concurrently

STATUS_KEYS = ("pending", "running", "succeeded", "dead")


class TestStats(QueueTestCase):
    def test_counts_and_total(self):
        for i in range(4):
            self.queue.enqueue({"i": i})
        jobs = []
        for w in ("w1", "w2", "w3", "w4"):
            job = self.queue.claim(w)
            self.assertIsNotNone(job)
            jobs.append((w, job.id))
        # All four are now running.
        self.queue.ack(jobs[0][1], jobs[0][0])       # -> succeeded
        # jobs[1] stays running.
        w2, jid2 = jobs[2]
        for _ in range(3):                            # -> dead
            self.queue.fail(jid2, w2, "boom")
            if self.queue.get(jid2).status == "dead":
                break
            self.clock.advance(10)
            self.queue.claim(w2)
        w3, jid3 = jobs[3]
        self.queue.fail(jid3, w3, "boom")            # -> pending (backoff)

        stats = self.service.stats()
        self.assertEqual(stats["pending"], 1)
        self.assertEqual(stats["running"], 1)
        self.assertEqual(stats["succeeded"], 1)
        self.assertEqual(stats["dead"], 1)
        self.assertEqual(stats["total"], 4)
        self.assertEqual(
            sum(stats[k] for k in STATUS_KEYS), stats["total"],
            "total must equal the sum of the four statuses",
        )

    def test_total_invariant_under_concurrency(self):
        stop = threading.Event()
        violations = []

        def enqueuer(i):
            for n in range(20):
                self.queue.enqueue({"t": i, "n": n})
            return True

        def sampler():
            while not stop.is_set():
                stats = self.service.stats()
                if stats["total"] != sum(stats[k] for k in STATUS_KEYS):
                    violations.append(stats)

        sampler_thread = threading.Thread(target=sampler)
        sampler_thread.start()
        results, errors = run_concurrently(enqueuer, 8)
        stop.set()
        sampler_thread.join(10)
        self.assertEqual(errors, [])
        self.assertEqual(violations, [], "total invariant violated during concurrency")
        stats = self.service.stats()
        self.assertEqual(stats["total"], 160)


if __name__ == "__main__":
    unittest.main()
