# Concurrent drains and controlled failures

## 0.3.0 candidate · Windows

Run `python examples/benchmark_matrix.py` after installation. The [20 individual runs](benchmark-matrix.jsonl) include one environment header. Windows, Python 3.13.13, SQLite 3.50.4, 24 logical CPUs. Each run uses a new file database, 400 jobs and a 128-byte ASCII padding field. Each block runs all four settings, rotating the starting configuration between blocks. The 5% workload fails exactly the first attempt of every twentieth job, including index zero.

| Consumers | Faults | Jobs/s median (range) | Claim p50 / p95 / p99 ms | End-to-end p50 / p95 / p99 ms | Retries in five runs |
|---:|---:|---:|---:|---:|---:|
| 1 | 0% | 37.01 (33.32–41.75) | 12.749 / 15.710 / 29.369 | 8,063.965 / 10,612.825 / 10,796.287 | 0 |
| 4 | 0% | 80.66 (78.87–82.92) | 10.225 / 56.964 / 176.965 | 4,981.547 / 5,176.310 / 5,281.106 | 0 |
| 1 | 5% | 34.33 (26.15–39.20) | 12.855 / 16.491 / 27.113 | 8,258.997 / 11,111.713 / 15,170.878 | 100 |
| 4 | 5% | 69.73 (66.92–71.86) | 11.191 / 57.429 / 161.736 | 5,111.545 / 5,794.443 / 8,856.234 | 100 |

Each latency entry is the median of five per-run nearest-rank percentiles. Claim samples include successful claim calls, including those for retries. Throughput starts after the last enqueue and includes worker startup, retry waits and pool shutdown. End-to-end time starts immediately before each enqueue and ends after that job's successful acknowledgement. Workers start after the whole batch is submitted, so early jobs also wait for later enqueues.

All 8,000 submitted IDs finished successfully. Each injected job had two deliveries and every other job had one, for 8,200 deliveries, 200 retries, zero missing IDs and zero duplicate completions. All runs ended with 400 succeeded and zero pending, running or dead. The script checks the delivery count of each ID and raises on an inconsistent run. These measurements cover database outcomes. They cannot establish exactly-once external effects.

Compare worker counts within each fault rate and faults within each worker count. Local filesystem latency, process startup and competing load vary. Five blocks describe this host and workload, with limited precision for tail latency.

## Historical 0.2.0 measurements

The older experiment below varied two factors at once and used longer queues. Keep it separate from the controlled runs above.

Windows · Python 3.13.13 · SQLite 3.50.4 · 24 logical CPUs. Each run starts with 1,000 jobs and a 128-byte ASCII padding field. The timer includes process startup, claim and completion, retry delays and pool shutdown. It excludes enqueue. The percentiles measure successful claim calls, including SQLite work and contention. They do not isolate lock wait or measure end-to-end latency.

~~~sh
python examples/benchmark.py --workers 1
python examples/benchmark.py --workers 4 --fail-every 20
~~~

| Setting | Trial | Jobs/s | p50 ms | p95 ms | p99 ms | Redelivered |
|---|---:|---:|---:|---:|---:|---:|
| Single process | 1 | 90.4 | 5.247 | 6.641 | 8.009 | 0 |
| Single process | 2 | 65.45 | 5.482 | 14.077 | 20.091 | 0 |
| Single process | 3 | 35.12 | 13.64 | 18.877 | 29.193 | 0 |
| Single process | 4 | 40.72 | 11.58 | 16.099 | 24.364 | 0 |
| Single process | 5 | 42.12 | 11.089 | 15.518 | 20.858 | 0 |
| Four processes with retries | 1 | 81.44 | 8.629 | 48.217 | 222.554 | 50 |
| Four processes with retries | 2 | 118.15 | 9.289 | 45.986 | 76.366 | 50 |
| Four processes with retries | 3 | 111.09 | 10.263 | 42.909 | 69.445 | 50 |
| Four processes with retries | 4 | 116.24 | 8.843 | 47.596 | 77.81 | 50 |
| Four processes with retries | 5 | 118.53 | 9.028 | 42.434 | 71.201 | 50 |

All 10,000 job IDs finished once. Injecting 50 handler failures per run produced exactly 250 redeliveries across five runs. An external effect can still happen twice. Deduplicate at the destination. These configurations vary both worker count and fault rate, so their throughput difference cannot be attributed to either variable alone.

The separate process recovery test uses a real child exit after claiming a job, with an injected clock to reach the exact deadline. See [the test](../tests/test_process_recovery.py).
