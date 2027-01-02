"""Competing SQLite connections, with a deterministic late acknowledgement."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from math import ceil
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from time import perf_counter_ns

from jobqueue import Clock, JobQueue, LeaseOwnershipError


class TestClock(Clock):
    instant = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def now(self):
        return self.instant


def measure(count=40, workers=4):
    with TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "jobs.sqlite")
        clock = TestClock()
        main = JobQueue(path, clock=clock)
        try:
            key = main.enqueue({"item": "recover"})
            old = main.claim_with_lease("owner", lease_seconds=2)
            clock.instant += timedelta(seconds=2)
            if main.requeue_expired() != 1 or main.claim_with_lease("owner") is not None:
                raise AssertionError("expiry or retry backoff")
            clock.instant += timedelta(seconds=1)
            replacement = main.claim_with_lease("owner")
            try:
                main.ack(key, "owner", lease_token=old.lease_token)
            except LeaseOwnershipError:
                main.ack(key, "owner", lease_token=replacement.lease_token)
            else:
                raise AssertionError("stale acknowledgement accepted")
            expected = {main.enqueue({"item": i}) for i in range(count)}
            gate = Barrier(workers, timeout=30)

            def claim(worker):
                queue = JobQueue(path, clock=clock)
                times = {}
                try:
                    gate.wait()
                    while True:
                        start = perf_counter_ns()
                        job = queue.claim_with_lease(worker)
                        if job is None:
                            return times
                        elapsed = perf_counter_ns() - start
                        if job.id in times:
                            raise AssertionError("worker claimed an item twice")
                        times[job.id] = elapsed / 1e6
                        queue.ack(job.id, worker, lease_token=job.lease_token)
                finally:
                    queue.close()

            with ThreadPoolExecutor(max_workers=workers) as pool:
                runs = list(pool.map(claim, [f"worker-{i}" for i in range(workers)]))
            ids = [key for run in runs for key in run]
            if len(ids) != len(expected) or set(ids) != expected:
                raise AssertionError("missing or duplicated claim")
            if any(main.get(i).status != "succeeded" for i in ids + [key]):
                raise AssertionError("missing acknowledgement")
            latencies = sorted(ms for run in runs for ms in run.values())
            return {"worker_counts": list(map(len, runs)), "recovered": 1,
                    "p50_ms": latencies[ceil(.50 * count) - 1], "p95_ms": latencies[ceil(.95 * count) - 1]}
        finally:
            main.close()


if __name__ == "__main__":
    print(measure())
