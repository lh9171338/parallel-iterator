# API Reference

## Table of Contents

- [Base Classes](#base-classes)
- [Sequential Executor](#sequential-executor)
- [Process-based Executors](#process-based-executors)
- [Thread-based Executors](#thread-based-executors)
- [Async Executors](#async-executors)
- [Parallel Executors](#parallel-executors)

---

## Base Classes

### Executor

Abstract base class for all executors.

```python
class Executor:
    def __init__(self, func, total=None, desc=None, disable_pbar=False):
        """
        Args:
            func: The function to execute for each task
            total: Number of iterations (inferred from list arguments if not specified)
            desc: Description for progress bar (uses func.__name__ if not specified)
            disable_pbar: Whether to disable the progress bar (default: False)
        """
```

### AutoExecutor

Base class for auto-switching executors. Automatically selects an appropriate executor based on the input arguments.

```python
from parallel_iterator import AutoExecutor

class AutoExecutor(Executor):
    def __init__(self, executor_cls, func, **kwargs):
        """
        Args:
            executor_cls: The executor class to use (if None, uses the original function directly)
            func: The function to execute for each task
            **kwargs: Additional arguments passed to the executor class
        """
```

**Parameters:**
- `executor_cls` (type | None): The executor class to instantiate. If `None`, the original function is used directly without wrapping.
- `func` (callable): The function to execute for each task
- `**kwargs`: Additional keyword arguments passed to the executor class constructor

**Note:** This class is typically not used directly. Instead, use the `Auto*` variant executors (e.g., `AutoProcessExecutor`, `AutoThreadExecutor`) which inherit from this class.

---

## Sequential Executor

### SequentialExecutor

Execute tasks sequentially in a single process.

```python
from parallel_iterator import SequentialExecutor

executor = SequentialExecutor(func, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**Parameters:**
- `func` (callable): The function to execute for each task
- `total` (int | None): Number of iterations (inferred from list arguments if not specified)
- `desc` (str | None): Description for progress bar (uses `func.__name__` if not specified)
- `disable_pbar` (bool): Whether to disable the progress bar

**Example:**
```python
def process(a, b, op="+"):
    return a + b if op == "+" else a - b

executor = SequentialExecutor(process)
results = executor.run([1, 2, 3], [4, 5, 6], op="+")
# results: [5, 7, 9]
```

---

## Process-based Executors

### ProcessExecutor


Execute tasks in parallel using multiple processes.

```python
from parallel_iterator import ProcessExecutor

executor = ProcessExecutor(func, nprocs=cpu_count(), use_pool=True, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**Parameters:**
- `func` (callable): The function to execute for each task
- `total` (int | None): Number of iterations (inferred from list arguments if not specified)
- `nprocs` (int): Number of worker processes (default: CPU count)
- `use_pool` (bool): Whether to use multiprocessing.Pool (default: True)
- `desc` (str | None): Description for progress bar (uses `func.__name__` if not specified)
- `disable_pbar` (bool): Whether to disable the progress bar

**Example:**
```python
def compute(x, y):
    return x * y

executor = ProcessExecutor(compute, nprocs=4)
results = executor.run([1, 2, 3, 4], [10, 20, 30, 40])
# results: [10, 40, 90, 160]
```

---

### AutoProcessExecutor


Process executor that automatically falls back to sequential execution when `nprocs=1`.

```python
from parallel_iterator import AutoProcessExecutor

executor = AutoProcessExecutor(func, nprocs=1, use_pool=True, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**Parameters:** Same as `ProcessExecutor`

---

### BoundedProcessExecutor

Process executor with bounded resource slots. Useful when tasks require exclusive access to limited resources (e.g., GPU devices, network ports).

```python
from parallel_iterator import BoundedProcessExecutor

executor = BoundedProcessExecutor(func, nprocs=2, use_pool=True, desc=None, disable_pbar=False)
results = executor.run(*args_lists, resource_arg=[resource1, resource2], **kwargs)
```

**Parameters:**
- `func` (callable): Function that accepts a resource slot as a keyword argument
- `total` (int | None): Number of iterations (inferred from list arguments if not specified)
- `nprocs` (int): Number of worker processes (must equal the number of resource slots)
- `use_pool` (bool): Whether to use multiprocessing.Pool
- `desc` (str | None): Description for progress bar (uses `func.__name__` if not specified)
- `disable_pbar` (bool): Whether to disable the progress bar

**Example:**
```python
def gpu_task(data, gpu_id=0):
    # Process data on specific GPU
    return f"Processed {data} on GPU {gpu_id}"

executor = BoundedProcessExecutor(gpu_task, nprocs=2)
results = executor.run([1, 2, 3, 4], gpu_id=[0, 1])
```

---

### AutoBoundedProcessExecutor


Bounded process executor that automatically falls back to sequential execution when `nprocs=1`.

```python
from parallel_iterator import AutoBoundedProcessExecutor

executor = AutoBoundedProcessExecutor(func, nprocs=2, use_pool=True, disable_pbar=False)
```

**Parameters:** Same as `BoundedProcessExecutor`

---

## Thread-based Executors

### ThreadExecutor

Execute tasks in parallel using a thread pool. Ideal for I/O-bound tasks.

```python
from parallel_iterator import ThreadExecutor

executor = ThreadExecutor(func, nworkers=2, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**Parameters:**
- `func` (callable): The function to execute for each task
- `total` (int | None): Number of iterations (inferred from list arguments if not specified)
- `nworkers` (int): Number of worker threads (default: 2)
- `desc` (str | None): Description for progress bar (uses `func.__name__` if not specified)
- `disable_pbar` (bool): Whether to disable the progress bar

**Example:**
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

Thread pool executor that automatically falls back to sequential execution when `nworkers=1`.

```python
from parallel_iterator import AutoThreadExecutor

executor = AutoThreadExecutor(func, nworkers=1, disable_pbar=False)
```

**Parameters:** Same as `ThreadExecutor`

---

## Async Executors

### AsyncExecutor

Execute async tasks concurrently in a single process using asyncio.

```python
from parallel_iterator import AsyncExecutor

executor = AsyncExecutor(async_func, concurrency=0, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**Parameters:**
- `async_func` (coroutine function): The async function to execute
- `total` (int | None): Number of iterations (inferred from list arguments if not specified)
- `concurrency` (int): Concurrency limit, 0 means no limit (default: 0)
- `desc` (str | None): Description for progress bar (uses `func.__name__` if not specified)
- `disable_pbar` (bool): Whether to disable the progress bar

**Example:**
```python
import asyncio

async def async_fetch(url, delay=0.1):
    await asyncio.sleep(delay)
    return f"Fetched: {url}"

executor = AsyncExecutor(async_fetch)
results = executor.run(["url1", "url2", "url3"], delay=0.05)
```

---

### AsyncProcessExecutor

Execute async tasks across multiple processes using aiomultiprocess.

```python
from parallel_iterator import AsyncProcessExecutor

executor = AsyncProcessExecutor(async_func, nprocs=cpu_count(), concurrency=16, desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**Parameters:**
- `async_func` (coroutine function): The async function to execute
- `nprocs` (int): Number of worker processes (default: CPU count)
- `concurrency` (int): Concurrency limit per process (default: 16)
- `desc` (str | None): Description for progress bar (uses `func.__name__` if not specified)
- `disable_pbar` (bool): Whether to disable the progress bar

---

### AutoAsyncProcessExecutor


Async process executor that automatically falls back to `AsyncExecutor` when `nprocs=1`.

```python
from parallel_iterator import AutoAsyncProcessExecutor

executor = AutoAsyncProcessExecutor(async_func, nprocs=1, disable_pbar=False)
```

**Parameters:** Same as `AsyncProcessExecutor`

---

## Parallel Executors

These executors split input data among processes and can work with either single-task or batch-processing functions.

### TaskParallelExecutor

Split data and distribute to processes. Each process calls the function once per item.

```python
from parallel_iterator import TaskParallelExecutor

executor = TaskParallelExecutor(func, nprocs=cpu_count(), desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**Parameters:**
- `func` (callable): Function that processes a single item
- `nprocs` (int): Number of worker processes (default: CPU count)
- `desc` (str | None): Description for progress bar (uses `func.__name__` if not specified)
- `disable_pbar` (bool): Whether to disable the progress bar

**Example:**
```python
def process_item(x, y, factor=1):
    return (x + y) * factor

executor = TaskParallelExecutor(process_item, nprocs=4)
results = executor.run([1, 2, 3, 4], [10, 20, 30, 40], factor=2)
# results: [22, 44, 66, 88]
```

---

### BatchParallelExecutor

Split data and distribute to processes. Each process calls the function once with a batch of items.

```python
from parallel_iterator import BatchParallelExecutor

executor = BatchParallelExecutor(batch_func, nprocs=cpu_count(), desc=None, disable_pbar=False)
results = executor.run(*args_lists, **kwargs)
```

**Parameters:**
- `batch_func` (callable): Function that processes a batch of items (receives lists)
- `nprocs` (int): Number of worker processes (default: CPU count)
- `desc` (str | None): Description for progress bar (uses `func.__name__` if not specified)
- `disable_pbar` (bool): Whether to disable the progress bar

**Example:**
```python
def process_batch(x_list, y_list, factor=1):
    return [(x + y) * factor for x, y in zip(x_list, y_list)]

executor = BatchParallelExecutor(process_batch, nprocs=4)
results = executor.run([1, 2, 3, 4, 5, 6, 7, 8], [10, 20, 30, 40, 50, 60, 70, 80], factor=2)
```

**Note:** Batch functions can optionally accept a `_counter` parameter for progress tracking:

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

Task parallel executor that automatically falls back to sequential execution when `nprocs=1`.

```python
from parallel_iterator import AutoTaskParallelExecutor

executor = AutoTaskParallelExecutor(func, nprocs=None, disable_pbar=False)
```

**Parameters:** Same as `TaskParallelExecutor`

---

### AutoBatchParallelExecutor

Batch parallel executor that automatically falls back to sequential execution when `nprocs=1`.

```python
from parallel_iterator import AutoBatchParallelExecutor

executor = AutoBatchParallelExecutor(batch_func, nprocs=None, disable_pbar=False)
```

**Parameters:** Same as `BatchParallelExecutor`

---

## Common Usage Patterns

### Progress Bar Control

All executors support disabling the progress bar:

```python
executor = ProcessExecutor(func, nprocs=4, disable_pbar=True)
```

### Keyword Arguments

Keyword arguments are passed to every function call:

```python
results = executor.run([1, 2, 3], [4, 5, 6], multiplier=10, verbose=True)
# Each call: func(1, 4, multiplier=10, verbose=True), func(2, 5, ...), etc.
```

### Error Handling

Exceptions raised in worker processes/threads are captured and re-raised in the main process. Positional arguments passed without keyword names will raise a `RuntimeError`:

```python
# This will raise RuntimeError - use keyword arguments instead
executor.run([1, 2], [3, 4], "+")  # Wrong!
executor.run([1, 2], [3, 4], op="+")  # Correct!
```

---

## Executor Selection Guide

| Scenario | Recommended Executor |
|----------|---------------------|
| CPU-bound tasks | `ProcessExecutor` |
| I/O-bound tasks | `ThreadExecutor` or `AsyncExecutor` |
| Need GPU/port binding | `BoundedProcessExecutor` |
| Async functions + multiprocessing | `AsyncProcessExecutor` |
| Batch data processing | `BatchParallelExecutor` |
| Single-task function + data splitting | `TaskParallelExecutor` |
| Uncertain about process count | Use `Auto*` series executors |
