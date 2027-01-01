# 0.3.0 (unreleased)

- Serialize cross-thread operations and close on a shared in-memory database. File connections and the lease API are unchanged.
- Exercise shutdown during reads and writes, stale acknowledgements, retries and the boundary between lease expiry and handler cancellation.
- Publish four controlled [benchmark configurations](docs/benchmark.md) with per-ID checks and end-to-end latency.

# 0.2.0

Workers now bind both completion and failure to a single claim. Explicit legacy claims retain the previous behavior. Opening an existing database adds a nullable column. Stop consumers and back up first. See [migration and recovery](docs/engineering.md) and [measurements](docs/benchmark.md).

# 0.1.0

Recover leases at the precise expiry instant. Cover concurrent recovery, owner checks, in-memory lifetime and a 100-job drain. Ship runnable examples.
