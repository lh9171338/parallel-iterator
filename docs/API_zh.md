# API 参考文档

## 目录

- [基类](#基类)
- [顺序执行器](#顺序执行器)
- [基于进程的执行器](#基于进程的执行器)
- [基于线程的执行器](#基于线程的执行器)
- [异步执行器](#异步执行器)
- [并行执行器](#并行执行器)

---

## 基类

### Executor

所有执行器的抽象基类。

```python
class Executor:
    def __init__(self, func, total=None, desc=None, disable_pbar=False):
        """
        参数:
            func: 要执行的函数
            desc: 进度条描述，若未指定则使用 func.__name__
            disable_pbar: 是否禁用进度条（默认: False）
        """
```

### AutoExecutor

自动选择执行器的基类。根据输入参数自动选择合适的执行器。

```python
from parallel_iterator import AutoExecutor

class AutoExecutor(Executor):
    def __init__(self, executor_cls, func, **kwargs):
        """
        参数:
            executor_cls: 要使用的执行器类（若为 None，则直接使用原函数）
            func: 要执行的函数
            **kwargs: 传递给执行器类的额外参数
        """
```

**参数:**
- `executor_cls` (type | None): 要实例化的执行器类。若为 `None`，则直接使用原函数而不进行包装。
- `func` (callable): 要执行的函数
- `**kwargs`: 传递给执行器类构造函数的额外关键字参数

**注意:** 通常不直接使用此类。请使用继承自此类的 `Auto*` 系列执行器（如 `AutoProcessExecutor`、`AutoThreadExecutor`）。

---

## 顺序执行器

### SequentialExecutor

在单进程中顺序执行任务。

```python
from parallel_iterator import SequentialExecutor

executor = SequentialExecutor(func, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**参数:**
- `func` (callable): 要执行的函数
- `total` (int | None): 迭代次数（若未指定，将从列表型参数推断）
- `desc` (str | None): 进度条描述，若未指定则使用 `func.__name__`
- `disable_pbar` (bool): 是否禁用进度条

**示例:**
```python
def process(a, b, op="+"):
    return a + b if op == "+" else a - b

executor = SequentialExecutor(process)
results = executor.run([1, 2, 3], [4, 5, 6], op="+")
# results: [5, 7, 9]
```

---

## 基于进程的执行器

### ProcessExecutor


使用多个进程并行执行任务。

```python
from parallel_iterator import ProcessExecutor

executor = ProcessExecutor(func, nprocs=cpu_count(), use_pool=True, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**参数:**
- `func` (callable): 要执行的函数
- `total` (int | None): 迭代次数（若未指定，将从列表型参数推断）
- `nprocs` (int): 工作进程数（默认: CPU 核心数）
- `use_pool` (bool): 是否使用 multiprocessing.Pool（默认: True）
- `pbar_refresh_interval` (float): 进度条刷新间隔，仅在 `use_pool=False` 时有效（默认: 1.0秒）
- `desc` (str | None): 进度条描述，若未指定则使用 `func.__name__`
- `disable_pbar` (bool): 是否禁用进度条

**示例:**
```python
def compute(x, y):
    return x * y

executor = ProcessExecutor(compute, nprocs=4)
results = executor.run([1, 2, 3, 4], [10, 20, 30, 40])
# results: [10, 40, 90, 160]
```

---

### AutoProcessExecutor


当 `nprocs=1` 时自动回退到顺序执行的进程执行器。

```python
from parallel_iterator import AutoProcessExecutor

executor = AutoProcessExecutor(func, nprocs=cpu_count(), use_pool=True, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**参数:** 同 `ProcessExecutor`

---

### BoundedProcessExecutor


带资源绑定的进程执行器。适用于任务需要独占有限资源（如 GPU 设备、网络端口）的场景。

```python
from parallel_iterator import BoundedProcessExecutor

executor = BoundedProcessExecutor(func, nprocs=2, use_pool=True, desc=None, disable_pbar=False)
results = executor.run(*args_lists, resource_arg=[resource1, resource2], **kwargs)
```

**参数:**
- `func` (callable): 接受资源槽位作为关键字参数的函数
- `total` (int | None): 迭代次数（若未指定，将从列表型参数推断）
- `nprocs` (int): 工作进程数（必须等于资源槽位数）
- `use_pool` (bool): 是否使用 multiprocessing.Pool
- `pbar_refresh_interval` (float): 进度条刷新间隔
- `desc` (str | None): 进度条描述，若未指定则使用 `func.__name__`
- `disable_pbar` (bool): 是否禁用进度条

**示例:**
```python
def gpu_task(data, gpu_id=0):
    # 在指定 GPU 上处理数据
    return f"在 GPU {gpu_id} 上处理了 {data}"

executor = BoundedProcessExecutor(gpu_task, nprocs=2)
results = executor.run([1, 2, 3, 4], gpu_id=[0, 1])
```

**注意:** 资源参数（长度等于 `nprocs`）会按进程绑定，而非按任务分配。

---

### AutoBoundedProcessExecutor


当 `nprocs=1` 时自动回退到顺序执行的资源绑定进程执行器。

```python
from parallel_iterator import AutoBoundedProcessExecutor

executor = AutoBoundedProcessExecutor(func, nprocs=2, use_pool=True, disable_pbar=False)
```

**参数:** 同 `BoundedProcessExecutor`

---

## 基于线程的执行器

### ThreadExecutor

使用线程池并行执行任务。适用于 I/O 密集型任务。

```python
from parallel_iterator import ThreadExecutor

executor = ThreadExecutor(func, nworkers=2, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**参数:**
- `func` (callable): 要执行的函数
- `total` (int | None): 迭代次数（若未指定，将从列表型参数推断）
- `nworkers` (int): 工作线程数（默认: 2）
- `desc` (str | None): 进度条描述，若未指定则使用 `func.__name__`
- `disable_pbar` (bool): 是否禁用进度条

**示例:**
```python
import requests

def fetch_url(url, timeout=10):
    response = requests.get(url, timeout=timeout)
    return response.status_code

executor = ThreadExecutor(fetch_url, nworkers=10)
results = executor.run(["http://example1.com", "http://example2.com"], timeout=5)
```

---

### AutoThreadExecutor

当 `nworkers=1` 时自动回退到顺序执行的线程池执行器。

```python
from parallel_iterator import AutoThreadExecutor

executor = AutoThreadExecutor(func, nworkers=2, disable_pbar=False)
```

**参数:** 同 `ThreadExecutor`

---

## 异步执行器

### AsyncExecutor

使用 asyncio 在单进程中并发执行异步任务。

```python
from parallel_iterator import AsyncExecutor

executor = AsyncExecutor(async_func, concurrency=0, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**参数:**
- `async_func` (coroutine function): 要执行的异步函数
- `total` (int | None): 迭代次数（若未指定，将从列表型参数推断）
- `concurrency` (int): 并发限制，0 表示不限制（默认: 0）
- `desc` (str | None): 进度条描述，若未指定则使用 `func.__name__`
- `disable_pbar` (bool): 是否禁用进度条

**示例:**
```python
import asyncio

async def async_fetch(url, delay=0.1):
    await asyncio.sleep(delay)
    return f"已获取: {url}"

executor = AsyncExecutor(async_fetch)
results = executor.run(["url1", "url2", "url3"], delay=0.05)
```

---

### AsyncProcessExecutor

使用 aiomultiprocess 跨多进程执行异步任务。

```python
from parallel_iterator import AsyncProcessExecutor

executor = AsyncProcessExecutor(async_func, nprocs=cpu_count(), concurrency=16, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**参数:**
- `async_func` (coroutine function): 要执行的异步函数
- `total` (int | None): 迭代次数（若未指定，将从列表型参数推断）
- `nprocs` (int): 工作进程数（默认: CPU 核心数）
- `concurrency` (int): 每个进程的并发限制（默认: 16）
- `desc` (str | None): 进度条描述，若未指定则使用 `func.__name__`
- `disable_pbar` (bool): 是否禁用进度条

---

### AutoAsyncProcessExecutor


当 `nprocs=1` 时自动回退到 `AsyncExecutor` 的异步进程执行器。

```python
from parallel_iterator import AutoAsyncProcessExecutor

executor = AutoAsyncProcessExecutor(async_func, nprocs=cpu_count(), disable_pbar=False)
```

**参数:** 同 `AsyncProcessExecutor`

---

## 并行执行器

这些执行器将输入数据分割到多个进程中，支持单任务函数或批处理函数。

### TaskParallelExecutor

分割数据并分发到各进程，每个进程对每个元素调用一次函数。

```python
from parallel_iterator import TaskParallelExecutor

executor = TaskParallelExecutor(func, nprocs=cpu_count(), pbar_refresh_interval=1.0, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**参数:**
- `func` (callable): 处理单个元素的函数
- `total` (int | None): 迭代次数（若未指定，将从列表型参数推断）
- `nprocs` (int): 工作进程数（默认: CPU 核心数）
- `pbar_refresh_interval` (float): 进度条刷新间隔（默认: 1.0秒）
- `desc` (str | None): 进度条描述，若未指定则使用 `func.__name__`
- `disable_pbar` (bool): 是否禁用进度条

**示例:**
```python
def process_item(x, y, factor=1):
    return (x + y) * factor

executor = TaskParallelExecutor(process_item, nprocs=4)
results = executor.run([1, 2, 3, 4], [10, 20, 30, 40], factor=2)
# results: [22, 44, 66, 88]
```

---

### BatchParallelExecutor

分割数据并分发到各进程，每个进程对一批数据调用一次函数。

```python
from parallel_iterator import BatchParallelExecutor

executor = BatchParallelExecutor(batch_func, nprocs=cpu_count(), pbar_refresh_interval=1.0, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**参数:**
- `batch_func` (callable): 处理批量数据的函数（接收列表）
- `nprocs` (int): 工作进程数（默认: CPU 核心数）
- `pbar_refresh_interval` (float): 进度条刷新间隔（默认: 1.0秒）
- `desc` (str | None): 进度条描述，若未指定则使用 `func.__name__`
- `disable_pbar` (bool): 是否禁用进度条

**示例:**
```python
def process_batch(x_list, y_list, factor=1):
    return [(x + y) * factor for x, y in zip(x_list, y_list)]

executor = BatchParallelExecutor(process_batch, nprocs=4)
results = executor.run([1, 2, 3, 4, 5, 6, 7, 8], [10, 20, 30, 40, 50, 60, 70, 80], factor=2)
```

**进度条支持:** 批处理函数可以选择接受 `_counter` 参数用于进度跟踪：

```python
def process_batch_with_progress(x_list, y_list, _counter=None):
    results = []
    for x, y in zip(x_list, y_list):
        results.append(x + y)
        if _counter is not None:
            with _counter.get_lock():
                _counter.value += 1
    return results
```

---

### AutoTaskParallelExecutor

当 `nprocs=1` 时自动回退到顺序执行的任务并行执行器。

```python
from parallel_iterator import AutoTaskParallelExecutor

executor = AutoTaskParallelExecutor(func, nprocs=cpu_count(), disable_pbar=False)
```

**参数:** 同 `TaskParallelExecutor`

---

### AutoBatchParallelExecutor

当 `nprocs=1` 时自动回退到直接调用原函数的批量并行执行器。

```python
from parallel_iterator import AutoBatchParallelExecutor

executor = AutoBatchParallelExecutor(batch_func, nprocs=cpu_count(), disable_pbar=False)
```

**参数:** 同 `BatchParallelExecutor`

---

## 通用使用模式

### 进度条控制

所有执行器都支持禁用进度条：

```python
executor = ProcessExecutor(func, nprocs=4, disable_pbar=True)
```

### 关键字参数

关键字参数会传递给每次函数调用：

```python
results = executor.run([1, 2, 3], [4, 5, 6], multiplier=10, verbose=True)
# 每次调用: func(1, 4, multiplier=10, verbose=True), func(2, 5, ...), 等等
```

### 参数规则

- **静态参数必须在动态参数之前**：非列表类型的参数被视为静态参数，会传递给每次调用
- **动态参数**：列表类型的参数会按索引分发到每次调用

### 错误处理

工作进程/线程中抛出的异常会被捕获并在主进程中重新抛出。

**重要**: 位置参数如果不使用关键字名称传递会引发 `RuntimeError`：

```python
# 这会引发 RuntimeError - 请使用关键字参数
executor.run([1, 2], [3, 4], "+")  # 错误!
executor.run([1, 2], [3, 4], op="+")  # 正确!
```

---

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
