# What a retry costs in a local queue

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
