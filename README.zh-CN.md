# Reliable Job Queue

[工程案例与设计取舍](docs/engineering.md) · [项目来源与贡献范围](PROVENANCE.md) · [持续集成记录](https://github.com/dassin-alan/reliable-job-queue/actions/workflows/ci.yml)

[English](README.md)

通过 SQLite 保存 JSON 任务，按幂等键去重，用有期限的租约领取工作。

新版 Worker 会核对每次领取的租约标识。自行调度时，使用下面的接口并把同一标识传给 ack 或 fail。旧接口 claim 仍要求每个进程使用唯一名称。

~~~python
from jobqueue import JobQueue

queue = JobQueue(":memory:")
queue.enqueue({"file": "example"})
job = queue.claim_with_lease("reader")
queue.ack(job.id, "reader", lease_token=job.lease_token)
queue.close()
~~~

[查看并发与故障注入实测](docs/benchmark.md)

0.3.0 允许多线程共用同一个 `:memory:` 实例。建议先等待消费者退出再关闭，关闭后继续访问会抛出 `sqlite3.ProgrammingError`。文件数据库仍按操作独立连接。租约到期无法中止处理函数，外部操作应按任务 ID 去重，详见[并发与超时边界](docs/concurrency.md)。

四组控制变量实验每轮 400 项、每组五轮。共完成 8,000 项任务，注入 200 次重试，数据库中未出现重复完成。运行 `python examples/benchmark_matrix.py` 可复现。

## 快速开始

在干净的 Python 3.12+ 虚拟环境中从仓库根目录运行。构建使用 setuptools，运行仅依赖标准库。

~~~sh
python -m pip install .
python examples/basic_worker.py
python examples/multi_worker.py
python examples/crash_recovery.py
python -m unittest discover -v
~~~

先试内存队列，再让 20 个消费者处理临时数据库中的 100 项任务。恢复示例把时钟推进到租约刚好到期。应用需定期调用 requeue_expired。崩溃后同一任务可能再次执行，外部操作需保证幂等，每个工作进程使用独立标识。

## 设计

[Architecture](docs/architecture.md) · [State machine](docs/state-machine.md) · [Delivery](docs/delivery-semantics.md) · [Concurrency](docs/concurrency.md)

src/ 包含实现，examples/ 提供可执行示例，tests/ 保存回归测试。此快照整理自本地工程基准与修复代码。本次未新增许可。

运行 `python examples/contended_recovery.py`，复现过期租约的迟到签收，再观察四个 SQLite 连接竞争领取的次数和延迟。时钟为模拟值，数据库操作为真实执行。
