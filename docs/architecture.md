# Architecture

JobQueue validates payloads, allocates UUID strings and updates SQLite through Storage. Unique idempotency keys identify submissions. Each database operation owns a short transaction. Worker.run_once calls the handler only after the claim has committed. Inject Clock to control availability and expiry in tests. Stored timestamps use a single UTC format with microsecond precision.
