# Concurrency

BEGIN IMMEDIATE serializes the selection and update of a claim. Acknowledgement and failure check the owner, state and deadline in SQL. Recovery selects and updates leases expiring at or before the same clock value. File databases use WAL and a bounded busy timeout. Contention may still raise a SQLite exception. Prefer a local disk. A :memory: queue lives only until its owning instance closes.

## Sharing a queue between threads

Pass one `JobQueue(":memory:")` instance to the threads. Each instance owns one SQLite connection. The same reentrant lock serializes reads, write transactions and close. A separate instance starts empty. Processes need a file database. Each operation on a file opens its own connection and `close()` has no persistent connection to release.

Stop accepting work and join consumers before closing. Another thread calling `close()` waits for the active database operation. It does not wait for a handler running outside a transaction. Closing the memory queue repeatedly is safe. Subsequent database operations raise `sqlite3.ProgrammingError`. Create a new instance to start again.

## Timeouts

A busy timeout bounds SQLite lock waiting per attempt. A lease bounds the time to acknowledge a particular delivery. Neither stops Python handler code. At the exact lease deadline a late acknowledgement or failure is rejected. Use `requeue_expired()` to recover work and allow for backoff. A new claim can then overlap with an old handler. Bind each result to its lease token, enforce external request deadlines separately and deduplicate effects by job ID at the destination. The legacy `claim()` interface still needs unique, never-reused worker identities.
