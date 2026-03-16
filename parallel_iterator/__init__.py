# -*- encoding: utf-8 -*-
"""
parallel-iterator - A flexible parallel execution library for Python

This package provides various executor classes for parallel and concurrent execution
of functions across multiple processes, threads, or asynchronous contexts.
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
