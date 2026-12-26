# Concurrency

BEGIN IMMEDIATE serializes the selection and update of a claim. Acknowledgement and failure check the owner, state and deadline in SQL. Recovery selects and updates leases expiring at or before the same clock value. File databases use WAL and a bounded busy timeout. Contention may still raise a SQLite exception. Prefer a local disk. A :memory: queue lives only until its owning instance closes.
