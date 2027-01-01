"""Measure time per claim, job throughput and redelivery on a disposable database."""
import argparse
import json
import math
import multiprocessing as mp
import os
import platform
import sqlite3
import tempfile
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

from jobqueue import JobQueue


def percentiles(values):
    ordered = sorted(values)
    return {f"p{p}": round(ordered[math.ceil(len(ordered)*p/100)-1], 3)
            for p in (50, 95, 99)}


def drain(db, fail_every):
    queue = JobQueue(db)
    worker = str(os.getpid())
    durations, deliveries, finished = [], [], []
    try:
        while True:
            t0 = time.perf_counter()
            job = queue.claim_with_lease(worker)
            if job is None:
                break
            durations.append((time.perf_counter() - t0) * 1000)
            deliveries.append(job.id)
            if fail_every and job.payload["i"] % fail_every == 0 and job.attempts == 0:
                queue.fail(job.id, worker, "injected", lease_token=job.lease_token)
            else:
                queue.ack(job.id, worker, lease_token=job.lease_token)
                finished.append((job.id, time.perf_counter()))
    finally:
        queue.close()
    return durations, deliveries, finished


def measure(args):
    with tempfile.TemporaryDirectory() as tmp:
        db = os.path.join(tmp, "measure.db")
        queue = JobQueue(db)
        submitted = {}
        injected = set()
        for i in range(args.jobs):
            started = time.perf_counter()
            key = queue.enqueue({"i": i, "padding": "x" * args.padding})
            submitted[key] = started
            if args.fail_every and i % args.fail_every == 0:
                injected.add(key)
        expected = set(submitted)
        samples, attempts, finished = [], [], []
        start = time.perf_counter()
        with ProcessPoolExecutor(args.workers, mp_context=mp.get_context("spawn")) as pool:
            while len(finished) < args.jobs:
                futures = [pool.submit(drain, db, args.fail_every) for _ in range(args.workers)]
                for future in futures:
                    spans, deliveries, done = future.result(timeout=300)
                    attempts.extend(deliveries)
                    finished.extend(done)
                    samples.extend(spans)
                if len(finished) < args.jobs:
                    if not queue.stats()["pending"] or time.perf_counter() - start > 360:
                        raise RuntimeError("undrained queue")
                    time.sleep(0.05)
        elapsed = time.perf_counter() - start
        stats = queue.stats()
        queue.close()
        if (set(dict(finished)) != expected or len(finished) != len(expected)
                or stats["succeeded"] != len(expected) or stats["total"] != len(expected)):
            raise RuntimeError("missing or duplicate completion")
        counts = Counter(attempts)
        if counts != Counter(expected) + Counter(injected):
            raise RuntimeError("unexpected delivery count for a job")
        # perf_counter uses a common monotonic clock across processes on Python 3.12+.
        end_to_end = [(end - submitted[key]) * 1000 for key, end in finished]
        return dict(jobs=len(expected), workers=args.workers, padding_bytes=args.padding,
                    fail_every=args.fail_every, deliveries=len(attempts),
                    redeliveries=len(attempts) - len(expected), missing=0, duplicate_completions=0,
                    seconds=round(elapsed, 4), jobs_per_second=round(len(expected) / elapsed, 2),
                    retried_jobs=sum(n > 1 for n in counts.values()), terminal=stats,
                    claim_ms=percentiles(samples), end_to_end_ms=percentiles(end_to_end))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    for name, default in (("workers", 2), ("jobs", 1000), ("padding", 128),
                          ("fail-every", 0), ("repeat", 5)):
        p.add_argument("--" + name, type=int, default=default)
    args = p.parse_args()
    if min(args.jobs, args.workers, args.repeat) < 1 or min(args.padding, args.fail_every) < 0:
        p.error("jobs, workers and repeat must be positive, other values nonnegative")
    print(json.dumps(dict(os=platform.system(), python=platform.python_version(),
                          sqlite=sqlite3.sqlite_version, cpus=os.cpu_count())))
    for _ in range(args.repeat):
        print(json.dumps(measure(args)), flush=True)
