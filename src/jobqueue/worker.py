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
        job = self._queue.claim_with_lease(self._worker_id)
        if job is None:
            return False
        job_id, token = job.id, job.lease_token
        try:
            self._handler(job)
        except Exception as exc:
            self._queue.fail(job_id, self._worker_id, exc, lease_token=token)
        else:
            self._queue.ack(job_id, self._worker_id, lease_token=token)
        return True
