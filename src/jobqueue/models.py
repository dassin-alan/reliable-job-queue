"""Domain model and domain exceptions.

Domain exceptions have stable types and semantics and are covered by tests:
- ``JobNotFound``        - no row with the given id
- ``InvalidJobState``    - the row exists but is not in the expected state
- ``LeaseOwnershipError``- a different worker holds the lease
- ``LeaseExpired``       - the lease is still owned but has already expired
"""

import dataclasses
import datetime


class JobQueueError(Exception):
    """Base class for all job-queue domain errors."""


class JobNotFound(JobQueueError):
    def __init__(self, job_id):
        self.job_id = job_id
        super().__init__(f"job not found: {job_id}")


class InvalidJobState(JobQueueError):
    def __init__(self, job_id, current, expected):
        self.job_id = job_id
        self.current = current
        self.expected = expected
        super().__init__(f"job {job_id} is in state {current!r}, expected {expected!r}")


class LeaseOwnershipError(JobQueueError):
    def __init__(self, job_id, worker_id, owner):
        self.job_id = job_id
        self.worker_id = worker_id
        self.owner = owner
        super().__init__(f"job {job_id} is leased by {owner!r}, not {worker_id!r}")


class LeaseExpired(LeaseOwnershipError):
    def __init__(self, job_id, expires_at=None):
        self.job_id = job_id
        self.expires_at = expires_at
        JobQueueError.__init__(self, f"lease for job {job_id} has expired")


@dataclasses.dataclass
class Job:
    """A job record. All time fields are timezone-aware ``datetime`` objects."""

    id: str
    payload: object
    status: str
    idempotency_key: str | None
    attempts: int
    max_attempts: int
    available_at: datetime.datetime
    lease_owner: str | None
    lease_expires_at: datetime.datetime | None
    last_error: str | None
    created_at: datetime.datetime
    updated_at: datetime.datetime
    lease_token: str | None = None
