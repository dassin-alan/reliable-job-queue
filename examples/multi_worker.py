from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

from jobqueue import JobQueue


def drain(owner):
    handled = []
    while (job := queue.claim(owner)) is not None:
        handled.append(job.id)
        queue.ack(job.id, owner)
    return handled


with TemporaryDirectory() as root:
    queue = JobQueue(str(Path(root) / "jobs.db"))
    try:
        ids = {queue.enqueue({"i": i}) for i in range(100)}
        with ThreadPoolExecutor(max_workers=20) as pool:
            batches = pool.map(drain, [f"worker-{i}" for i in range(20)])
            completed = [key for batch in batches for key in batch]
        assert set(completed) == ids and len(completed) == len(ids)
        print(queue.stats())
    finally:
        queue.close()
