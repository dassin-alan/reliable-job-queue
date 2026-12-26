# Reliable Job Queue

[English](README.md)

通过 SQLite 保存 JSON 任务，按幂等键去重，用有期限的租约领取工作。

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
