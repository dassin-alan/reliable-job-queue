# SQLite job delivery · provenance

## Public baseline

[Starting revision cc29075](https://github.com/dassin-alan/reliable-job-queue/tree/cc29075)

A local engineering benchmark, published with contract tests and an exact-deadline recovery fix. The maintainer confirmed public maintenance for these changes.

## Changes in this iteration

Attempt-specific claims, worker integration, SQLite schema migration, a process crash test and a benchmark.

This iteration used AI assistance for implementation, documentation and test design. Review the actual patch and test output for the contribution. No additional license is granted here. Existing notices and upstream terms remain in effect.

At-least-once delivery still requires idempotent side effects. Old binaries cannot enforce the new check. Never mix worker versions on a live database.
