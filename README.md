# Reliable Job Queue

[简体中文](README.zh-CN.md)

Use SQLite to persist JSON jobs, deduplicate submissions and claim work under time-limited leases.

## Try it

Use Python 3.12+ in a fresh virtual environment. The package uses the standard library at runtime. Installation needs setuptools. Run from the repository root.

~~~sh
python -m pip install .
python examples/basic_worker.py
python examples/multi_worker.py
python examples/crash_recovery.py
python -m unittest discover -v
~~~

Start with the in-memory worker, then run twenty consumers against a temporary database. The recovery example advances an injected clock to the exact lease deadline. Call requeue_expired periodically. A handler can run again after a crash, so make effects idempotent and use unique worker IDs.

## Design

[Architecture](docs/architecture.md) · [State machine](docs/state-machine.md) · [Delivery](docs/delivery-semantics.md) · [Concurrency](docs/concurrency.md)

The implementation is in src/, runnable examples are in examples/, and tests/ holds the regression suite. This snapshot packages a local engineering benchmark with its fixes. No additional license is assigned here.
