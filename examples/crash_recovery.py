from datetime import datetime, timedelta, timezone

from jobqueue import Clock, JobQueue


class ManualClock(Clock):
    instant = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def now(self):
        return self.instant


clock = ManualClock()
queue = JobQueue(":memory:", clock=clock)
try:
    key = queue.enqueue({"task": "rebuild"})
    queue.claim("interrupted", lease_seconds=30)
    clock.instant += timedelta(seconds=30)
    assert queue.requeue_expired() == 1
    assert queue.requeue_expired() == 0
    clock.instant += timedelta(seconds=1)
    job = queue.claim("replacement")
    assert job.id == key
    queue.ack(key, "replacement")
    print(queue.stats())
finally:
    queue.close()
