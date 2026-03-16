# parallel-iterator

[English](README.md) | [中文](README_zh.md)

一个用于 Python 的并行迭代执行库，提供多种执行器用于并发和并行任务处理。

## 安装

```bash
pip install parallel-iterator
```

或从源码安装：

```bash
git clone https://github.com/lh9171338/parallel-iterator.git
cd parallel-iterator
pip install -e .
```

## 快速开始

```python
import time
from parallel_iterator import ProcessExecutor

# 定义任务函数
def process(a, b, delay=0.1):
    time.sleep(delay)
    return a + b

# 准备数据
a_list = [1, 2, 3, 4, 5]
b_list = [10, 20, 30, 40, 50]


# 使用多个进程并行执行
executor = ProcessExecutor(process, nprocs=4)
results = executor.run(a_list, b_list, delay=0.1)

print(results)  # [11, 22, 33, 44, 55]
```

## 执行器列表

### 顺序执行

| 执行器 | 描述 |
|--------|------|
| `SequentialExecutor` | 在单进程中顺序执行任务 |

### 基于进程的执行器

| 执行器 | 描述 |
|--------|------|
| `ProcessExecutor` | 使用多个进程并行执行任务 |
| `AutoProcessExecutor` | 进程执行器，当 `nprocs=1` 时自动回退到顺序执行 |
| `BoundedProcessExecutor` | 带资源绑定的进程执行器（如 GPU、端口） |
| `AutoBoundedProcessExecutor` | 自动切换的资源绑定进程执行器 |

### 基于线程的执行器

| 执行器 | 描述 |
|--------|------|
| `ThreadExecutor` | 使用线程池并行执行任务 |
| `AutoThreadExecutor` | 当 `nworkers=1` 时自动回退到顺序执行 |

### 异步执行器

| 执行器 | 描述 |
|--------|------|
| `AsyncExecutor` | 在单进程中并发执行异步任务 |
| `AsyncProcessExecutor` | 跨多进程执行异步任务 |
| `AutoAsyncProcessExecutor` | 自动切换的异步进程执行器 |

### 并行执行器（数据分割）

| 执行器 | 描述 |
|--------|------|
| `TaskParallelExecutor` | 分割数据并使用单任务函数处理每个元素 |
| `BatchParallelExecutor` | 分割数据并使用批处理函数处理批量数据 |
| `AutoTaskParallelExecutor` | 自动切换的任务并行执行器 |
| `AutoBatchParallelExecutor` | 自动切换的批量并行执行器 |

## 使用示例

### 使用 ProcessExecutor

```python
from parallel_iterator import ProcessExecutor

def compute(x, y, op="+"):
    if op == "+":
        return x + y
    return x - y

executor = ProcessExecutor(compute, nprocs=4)
results = executor.run([1, 2, 3], [4, 5, 6], op="+")
# results: [5, 7, 9]
```

### 使用 ThreadExecutor

```python
from parallel_iterator import ThreadExecutor

def io_task(url, timeout=10):
    # 模拟 I/O 操作
    return f"Downloaded: {url}"

executor = ThreadExecutor(io_task, nworkers=8)
results = executor.run(["url1", "url2", "url3"], timeout=5)
```

### 使用 AsyncExecutor

```python
import asyncio
from parallel_iterator import AsyncExecutor

async def async_task(item, delay=0.1):
    await asyncio.sleep(delay)
    return item * 2

executor = AsyncExecutor(async_task)
results = executor.run([1, 2, 3, 4, 5], delay=0.1)
# results: [2, 4, 6, 8, 10]
```

### 使用 BatchParallelExecutor

```python
from parallel_iterator import BatchParallelExecutor

def process_batch(items_a, items_b, factor=1):
    return [a + b * factor for a, b in zip(items_a, items_b)]

executor = BatchParallelExecutor(process_batch, nprocs=4)
results = executor.run([1, 2, 3, 4], [10, 20, 30, 40], factor=2)
# results: [21, 42, 63, 84]
```

## 执行器选择指南

| 场景 | 推荐执行器 |
|------|-----------|
| CPU 密集型任务 | `ProcessExecutor` |
| I/O 密集型任务 | `ThreadExecutor` 或 `AsyncExecutor` |
| 需要绑定 GPU/端口 | `BoundedProcessExecutor` |
| 异步函数 + 多进程 | `AsyncProcessExecutor` |
| 批量数据处理 | `BatchParallelExecutor` |
| 单任务函数 + 数据分割 | `TaskParallelExecutor` |
| 不确定进程数量 | 使用 `Auto*` 系列执行器 |

## API 参考

- [API Reference (English)](docs/API.md)
- [API 参考文档 (中文)](docs/API_zh.md)

## 许可证

本项目采用 MIT 许可证 - 详情请参阅 [LICENSE](LICENSE) 文件。
