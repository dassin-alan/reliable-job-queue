"""Cross-process recovery against an actual SQLite file."""
import multiprocessing
import os
from concurrent.futures import ProcessPoolExecutor

from jobqueue import JobQueue
from tests.support import FakeClock, QueueTestCase


def interrupt(path):
    queue = JobQueue(path, clock=FakeClock())
    job = queue.claim_with_lease("restarted", lease_seconds=2)
    os._exit(17 if job else 18)  # no Python cleanup after a committed claim


def consume(path, index, start):
    clock = FakeClock()
    clock.advance(4)
    queue = JobQueue(path, clock=clock)
    owner = f"reader-{index}"
    keys = []
    try:
        start.wait(timeout=25)
        while (job := queue.claim_with_lease(owner)) is not None:
            queue.ack(job.id, owner, lease_token=job.lease_token)
            keys.append(job.id)
        return keys
    finally:
        queue.close()


class ProcessRecovery(QueueTestCase):
    def test_forced_exit_and_concurrent_drain(self):
        ctx = multiprocessing.get_context("spawn")
        path = self.queue._storage._db_path
        key = self.queue.enqueue({"step": 1})
        child = ctx.Process(target=interrupt, args=(path,))
        child.start()
        child.join(20)
        if child.is_alive():
            child.terminate()
            child.join()
            self.fail("claimed job did not exit")
        self.assertEqual(child.exitcode, 17)
        self.assertEqual(self.queue.get(key).status, "running")
        self.clock.advance(2)
        self.assertEqual(self.queue.requeue_expired(), 1)
        self.assertEqual(self.queue.requeue_expired(), 0)
        expected = {key}
        expected.update(self.queue.enqueue({"step": i}) for i in range(2, 51))
        with ctx.Manager() as manager, ProcessPoolExecutor(3, mp_context=ctx) as pool:
            gate = manager.Barrier(3)
            futures = [pool.submit(consume, path, i, gate) for i in range(3)]
            ids = [k for future in futures for k in future.result(timeout=45)]
        self.assertEqual(len(ids), 50)
        self.assertEqual(set(ids), expected)
        self.assertEqual(self.queue.stats()["succeeded"], 50)
        self.assertEqual(self.queue.get(key).attempts, 1)
