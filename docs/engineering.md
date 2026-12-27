# A delayed acknowledgement from a stopped worker can arrive after its name has been reused.

A worker takes a job, pauses beyond the lease and later submits its result. After recovery and backoff another worker with the same name may already own the job. A name alone cannot distinguish these two attempts. The regression tries both late success and late failure, then checks that only the newer claim can complete.

## Reproduce the case

From the repository root after installing the dependencies listed in the README, run

```sh
python -m unittest tests.test_lease_identity tests.test_process_recovery -v
```

## Decision 1 · Bind writes to a claim

Use claim_with_lease and pass job.lease_token to ack or fail. Worker does this automatically. The SQL update matches the token even if it is omitted. Legacy claim uses NULL and relies on unique process IDs. Treat tokens as concurrency identifiers, not credentials.

## Decision 2 · Read the clock inside the transaction

Taking time before waiting on a writer can accept a late acknowledgement. Read it once after the writer lock is acquired. Opening an older database adds a nullable column inside a transaction. Stop all old processes before upgrading. Before a downgrade drain strong leases and restore the verified pre-upgrade database if needed.

## Limits

At-least-once delivery still requires idempotent side effects. Old binaries cannot enforce the new check. Never mix worker versions on a live database.
