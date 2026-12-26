# Delivery semantics

The queue can redeliver a job after a handler produces a side effect and exits before acknowledgement. Use the job ID as a deduplication key at the destination. Enqueue idempotency alone cannot prevent duplicate effects. Give each process incarnation a unique owner ID, choose a lease long enough for your handler, and schedule recovery and monitoring of dead jobs separately.
