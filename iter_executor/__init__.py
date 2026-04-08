# -*- encoding: utf-8 -*-
"""
iter-executor - A Python library for executing iterables in parallel with flexible executors

This package provides various executor classes to iterate and execute tasks
across multiple processes, threads, or asynchronous contexts.
"""

__version__ = "1.0.0"

from .executor import (
    Executor,
    AutoExecutor,
    SequentialExecutor,
    ProcessExecutor,
    AutoProcessExecutor,
    BoundedProcessExecutor,
    AutoBoundedProcessExecutor,
    AsyncExecutor,
    AsyncProcessExecutor,
    AutoAsyncProcessExecutor,
    ThreadExecutor,
    AutoThreadExecutor,
    TaskParallelExecutor,
    BatchParallelExecutor,
    AutoTaskParallelExecutor,
    AutoBatchParallelExecutor,
)

__all__ = [
    "__version__",
    "Executor",
    "AutoExecutor",
    "SequentialExecutor",
    "ProcessExecutor",
    "AutoProcessExecutor",
    "BoundedProcessExecutor",
    "AutoBoundedProcessExecutor",
    "AsyncExecutor",
    "AsyncProcessExecutor",
    "AutoAsyncProcessExecutor",
    "ThreadExecutor",
    "AutoThreadExecutor",
    "TaskParallelExecutor",
    "BatchParallelExecutor",
    "AutoTaskParallelExecutor",
    "AutoBatchParallelExecutor",
]
