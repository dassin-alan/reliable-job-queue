# 0.2.0

Workers now bind both completion and failure to a single claim. Explicit legacy claims retain the previous behavior. Opening an existing database adds a nullable column. Stop consumers and back up first. See [migration and recovery](docs/engineering.md) and [measurements](docs/benchmark.md).

# 0.1.0

Recover leases at the precise expiry instant. Cover concurrent recovery, owner checks, in-memory lifetime and a 100-job drain. Ship runnable examples.
