"""QueueService.

stats() reads all four counters through a single GROUP BY query on one
connection, so the result is a single consistent snapshot (total always equals
the sum of the four statuses).
"""


class QueueService:
    def __init__(self, queue):
        self._queue = queue

    def stats(self):
        return self._queue.stats()

    def requeue_expired(self):
        return self._queue.requeue_expired()
