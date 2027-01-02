# Reliable Job Queue

**A delayed acknowledgement from a stopped worker can arrive after its name has been reused.** [Case study and design decisions](docs/engineering.md) · [Project origins](PROVENANCE.md) · [CI runs](https://github.com/dassin-alan/reliable-job-queue/actions/workflows/ci.yml)

[简体中文](README.zh-CN.md)

Use SQLite to persist JSON jobs, deduplicate submissions and claim work under time-limited leases.

Worker checks each attempt automatically. For a custom consumer, pass the same token to ack or fail. Legacy claim still requires unique process names.

~~~python
from jobqueue import JobQueue

queue = JobQueue(":memory:")
queue.enqueue({"file": "example"})
job = queue.claim_with_lease("reader")
queue.ack(job.id, "reader", lease_token=job.lease_token)
queue.close()
~~~

[See the process and fault injection results](docs/benchmark.md)

In 0.3.0, threads can share one `:memory:` instance. Join consumers before closing it. Later operations raise `sqlite3.ProgrammingError`. File databases retain per-operation connections. A lease deadline cannot cancel a handler. Use idempotent effects and [plan for redelivery](docs/concurrency.md).

The four controlled configurations use 400 jobs per run, five runs each. They completed 8,000 jobs with 200 injected retries and zero duplicate database completions. Run `python examples/benchmark_matrix.py` to repeat the experiment.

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

## Run a late acknowledgement against the replacement lease

After installation run `python examples/contended_recovery.py`. An injected clock reaches expiry and the retry boundary. A reused worker ID then attempts to acknowledge the replacement with an old lease token. Four real connections contend for 40 more jobs on a temporary SQLite file. The output reports worker counts and nearest-rank claim latency in milliseconds, excluding empty reads and acknowledgements. Lock fairness and exactly-once external effects remain outside the contract.
