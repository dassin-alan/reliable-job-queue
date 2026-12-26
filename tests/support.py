"""Shared test support: injectable FakeClock, concurrency helpers, base case.

This module is not collected by unittest discover (name does not start with
``test``).
"""

import datetime
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor


from jobqueue import Clock, JobQueue, QueueService  # noqa: E402

FIXED_START = datetime.datetime(2026, 1, 1, 12, 0, 0, tzinfo=datetime.timezone.utc)


class FakeClock(Clock):
    """Deterministic clock: time only moves when the test advances it."""

    def __init__(self, start=None):
        self._now = start or FIXED_START

    def now(self):
        return self._now

    def advance(self, seconds):
        self._now += datetime.timedelta(seconds=seconds)

    def set(self, dt):
        self._now = dt if dt.tzinfo else dt.replace(tzinfo=datetime.timezone.utc)


def run_concurrently(fn, n):
    """Run ``fn(i)`` on ``n`` threads released simultaneously via a barrier.

    Returns (results, errors) where results is a plain list of return values
    (thread completion order) and errors is a list of (index, exception).
    """
    barrier = threading.Barrier(n)
    results = []
    errors = []

    def target(i):
        barrier.wait()
        try:
            results.append(fn(i))
        except BaseException as exc:  # noqa: BLE001
            errors.append((i, exc))

    threads = [threading.Thread(target=target, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results, errors


def run_concurrently_executor(fn, n):
    """ThreadPoolExecutor variant that preserves per-future exceptions."""
    barrier = threading.Barrier(n)

    def target(i):
        barrier.wait()
        return fn(i)

    with ThreadPoolExecutor(max_workers=n) as ex:
        futures = [ex.submit(target, i) for i in range(n)]
    results = []
    errors = []
    for f in futures:
        try:
            results.append(f.result())
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)
    return results, errors


def rmtree_retry(path):
    for _ in range(10):
        try:
            shutil.rmtree(path)
            return
        except OSError:
            time.sleep(0.05)
    shutil.rmtree(path, ignore_errors=True)


class QueueTestCase(unittest.TestCase):
    """Base case: temp file DB + FakeClock + QueueService per test."""

    def setUp(self):
        self._tmpdir = tempfile.mkdtemp(prefix="jobqueue_contract_")
        self.db_path = os.path.join(self._tmpdir, "queue.db")
        self.clock = FakeClock()
        self.queue = JobQueue(self.db_path, clock=self.clock)
        self.service = QueueService(self.queue)

    def tearDown(self):
        try:
            self.queue.close()
        except Exception:
            pass
        rmtree_retry(self._tmpdir)
