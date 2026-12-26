"""Worker.

The handler always runs AFTER the claim transaction has been committed and
closed (JobQueue.claim returns a fully materialized Job). ack/fail are separate
short-lived transactions, so a long-running handler never holds a database
lock and never blocks other workers' database operations. The Worker never
touches the database directly.
"""


class Worker:
    def __init__(self, queue, worker_id, handler):
        self._queue = queue
        self._worker_id = worker_id
        self._handler = handler

    def run_once(self):
        job = self._queue.claim(self._worker_id)
        if job is None:
            return False
        try:
            self._handler(job)
        except Exception as exc:
            self._queue.fail(job.id, self._worker_id, exc)
        else:
            self._queue.ack(job.id, self._worker_id)
        return True
