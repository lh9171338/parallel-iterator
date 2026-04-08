# -*- encoding: utf-8 -*-
"""
@File    :   executor.py
@Time    :   2023/03/14 10:00:03
@Author  :   lihao57
@Version :   1.0
@Contact :   lihao57@baidu.com
"""

import threading
import multiprocessing
from concurrent.futures import ThreadPoolExecutor, as_completed
import tqdm
import tqdm.asyncio
import functools
import asyncio
import aiomultiprocess
import numpy as np
import time
import inspect
from typing import Callable, Optional, Type


def update_pbar(procs, counter, pbar, pbar_refresh_interval):
    """update function"""
    last_val = 0
    while any(p.is_alive() for p in procs):
        val = counter.value
        delta = val - last_val
        if delta > 0:
            pbar.update(delta)
            last_val = val
        time.sleep(pbar_refresh_interval)
    delta = counter.value - last_val
    if delta > 0:
        pbar.update(delta)


class Executor:
    """
    Executor

    Abstract base class for all executors.

    Parameters:
        func (callable): The function to execute for each task
        total (int | None): Number of iterations (inferred from list arguments if not specified)
        desc (str | None): Description for progress bar (uses `func.__name__` if not specified)
        disable_pbar (bool): Whether to disable the progress bar (default: False)
    """

    def __init__(
        self,
        func: Callable,
        total: Optional[int] = None,
        desc: Optional[str] = None,
        disable_pbar: bool = False,
        **kwargs,
    ):
        self.func = func
        self.total = total
        self.desc = desc if desc is not None else func.__name__
        self.disable_pbar = disable_pbar
        self.dynamic_args = None
        self.static_args = None
        self.dynamic_kwargs = None
        self.static_kwargs = None
        self.partial_func = None

    def parse(self, *args, **kwargs):
        """parse"""
        # infer the number of expected iterations from args
        if self.total is None:
            for arg in args:
                if isinstance(arg, list):
                    self.total = len(arg)
                    break

        # infer the number of expected iterations from kwargs
        if self.total is None:
            for _, value in kwargs.items():
                if isinstance(value, list):
                    self.total = len(value)
                    break

        assert self.total is not None, "Can not infer the number of expected iterations"

        # parse args
        self.dynamic_args = [[] for _ in range(self.total)]
        self.static_args = []
        dynamic_arg_flags = []
        for arg in args:
            if isinstance(arg, list):
                assert len(arg) == self.total, f"{len(arg)} != {self.total}"
                for i, val in enumerate(arg):
                    self.dynamic_args[i].append(val)
                dynamic_arg_flags.append(True)
            else:
                self.static_args.append(arg)
                dynamic_arg_flags.append(False)

        # Assert static arguments precede dynamic arguments
        if len(dynamic_arg_flags) > 1:
            dynamic_arg_flags = np.array(dynamic_arg_flags)
            if (dynamic_arg_flags[:-1] > dynamic_arg_flags[1:]).any():
                msg = ["dynamic" if flag else "static" for flag in dynamic_arg_flags]
                raise RuntimeError(f"Dynamic arguments precede static arguments: {msg}")

        # parse kwargs
        self.dynamic_kwargs = [{} for _ in range(self.total)]
        self.static_kwargs = {}
        for key, value in kwargs.items():
            if isinstance(value, list):
                assert len(value) == self.total, f"{len(value)} != {self.total}"
                for i, val in enumerate(value):
                    self.dynamic_kwargs[i][key] = val
            else:
                self.static_kwargs[key] = value

        # fix the static args
        self.partial_func = functools.partial(self.func, *self.static_args, **self.static_kwargs)

    def run(self, *args, **kwargs):
        """run"""
        raise NotImplementedError


class AutoExecutor(Executor):
    """
    Auto Executor

    Base class for auto-switching executors. Automatically selects an appropriate
    executor based on the input arguments.

    Parameters:
        executor_cls (type | None): The executor class to use (if None, uses the original function directly)
        func (callable): The function to execute for each task
        **kwargs: Additional arguments passed to the executor class
    """

    def __init__(
        self,
        executor_cls: Optional[Type[Executor]],
        func: Callable,
        **kwargs,
    ):
        if executor_cls:
            self._func = executor_cls(func=func, **kwargs).run
        else:
            self._func = func

    def run(self, *args, **kwargs):
        """run"""
        return self._func(*args, **kwargs)


class SequentialExecutor(Executor):
    """
    SequentialExecutor

    Execute tasks sequentially in a single process.

    Parameters:
        func (callable): The function to execute for each task
        total (int | None): Number of iterations (inferred from list arguments if not specified)
        desc (str | None): Description for progress bar (uses `func.__name__` if not specified)
        disable_pbar (bool): Whether to disable the progress bar

    Example:
        ```python
        def add(a, b):
            return a + b

        a = [1, 2]
        b = [3, 4]
        res = SequentialExecutor(add).run(a, b)
        print(res)
        # [4, 6]
        ```
    """

    def run(self, *args, **kwargs):
        """
        run
            - Please ensure that static arguments precede dynamic arguments
            - If the `total` is not specified, it will be inferred from the first list-type parameter
        """
        ret_list = []
        if "_counter" in kwargs:
            _counter = kwargs.pop("_counter")

            # parse
            self.parse(*args, **kwargs)

            # run
            for args, kwargs in zip(self.dynamic_args, self.dynamic_kwargs):
                ret_list.append(self.partial_func(*args, **kwargs))
                with _counter.get_lock():
                    _counter.value += 1
        else:
            # parse
            self.parse(*args, **kwargs)

            # run
            for args, kwargs in tqdm.tqdm(
                zip(self.dynamic_args, self.dynamic_kwargs),
                total=self.total,
                desc=self.desc,
                disable=self.disable_pbar,
            ):
                ret_list.append(self.partial_func(*args, **kwargs))
        return ret_list


class ProcessExecutor(Executor):
    """
    ProcessExecutor

    Execute tasks in parallel using multiple processes.

    Parameters:
        func (callable): The function to execute for each task
        total (int | None): Number of iterations (inferred from list arguments if not specified)
        nprocs (int): Number of worker processes (default: CPU count)
        use_pool (bool): Whether to use multiprocessing.Pool (default: True)
        pbar_refresh_interval (float): Progress bar refresh interval when `use_pool=False` (default: 1.0s)
        desc (str | None): Description for progress bar (uses `func.__name__` if not specified)
        disable_pbar (bool): Whether to disable the progress bar

    Example:
        ```python
        def add(a, b):
            return a + b

        a = [1, 2]
        b = [3, 4]
        # use `multiprocessing.Pool`
        res = ProcessExecutor(add).run(a, b)

        # use `multiprocessing.Process`
        res = ProcessExecutor(add, use_pool=False).run(a, b)

        print(res)
        # [4, 6]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nprocs: int = multiprocessing.cpu_count(),
        use_pool: bool = True,
        pbar_refresh_interval: float = 1.0,
        **kwargs,
    ):
        super().__init__(func=func, **kwargs)

        self.nprocs = nprocs if nprocs > 0 else multiprocessing.cpu_count()
        self.use_pool = use_pool
        self.pbar_refresh_interval = pbar_refresh_interval

    def _func_pool(self, args):
        """function when using `multiprocessing.Pool`"""
        idx = args[2]
        return idx, self.partial_func(*args[0], **args[1])

    def _func(self, input_queue, output_queue, counter):
        """function when using `multiprocessing.Process`"""
        while True:
            args = input_queue.get()
            if args is None:
                break

            idx = args[2]
            try:
                result = self.partial_func(*args[0], **args[1])
                output_queue.put((idx, result, None))
            except Exception as e:
                output_queue.put((idx, None, e))
            with counter.get_lock():
                counter.value += 1

    def run(self, *args, **kwargs):
        """
        run
            - Please ensure that static arguments precede dynamic arguments
            - If the `total` is not specified, it will be inferred from the first list-type parameter
        """
        # parse
        self.parse(*args, **kwargs)

        if self.use_pool:  # using `multiprocessing.Pool`
            # run
            ret_list = [None] * self.total
            with multiprocessing.Pool(self.nprocs) as p:
                for idx, result in tqdm.tqdm(
                    p.imap_unordered(self._func_pool, zip(self.dynamic_args, self.dynamic_kwargs, range(self.total))),
                    total=self.total,
                    desc=self.desc,
                    disable=self.disable_pbar,
                ):
                    ret_list[idx] = result
            return ret_list
        else:  # using `multiprocessing.Process`
            # initialize data queue
            input_queue = multiprocessing.Queue()
            output_queue = multiprocessing.Queue()
            for args in zip(self.dynamic_args, self.dynamic_kwargs, range(self.total)):
                input_queue.put(args)
            for _ in range(self.nprocs):
                input_queue.put(None)

            # initialize counter
            counter = multiprocessing.Value("i", 0)

            # run
            procs = []
            for _ in range(self.nprocs):
                p = multiprocessing.Process(target=self._func, args=(input_queue, output_queue, counter))
                procs.append(p)
                p.start()

            # display progress bar
            with tqdm.tqdm(total=self.total, desc=self.desc, disable=self.disable_pbar) as pbar:
                t = threading.Thread(
                    target=update_pbar, args=(procs, counter, pbar, self.pbar_refresh_interval), daemon=True
                )
                t.start()

                # Get output
                ret_list = [None] * self.total
                for _ in range(self.total):
                    idx, result, e = output_queue.get()
                    if e is not None:
                        # Terminate all processes
                        for p in procs:
                            p.terminate()

                        raise e
                    ret_list[idx] = result

                for p in procs:
                    p.join()
                t.join()

            return ret_list


class AutoProcessExecutor(AutoExecutor):
    """
    Auto ProcessExecutor

    Process executor that automatically falls back to sequential execution when `nprocs=1`.

    Parameters:
        Same as `ProcessExecutor`

    Example:
        ```python
        def add(a, b):
            return a + b

        a = [1, 2]
        b = [3, 4]
        # Use ProcessExecutor
        res = AutoProcessExecutor(add, nprocs=2).run(a, b)
        print(res)
        # [4, 6]

        # Use SequentialExecutor
        res = AutoProcessExecutor(add, nprocs=1).run(a, b)
        print(res)
        # [4, 6]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nprocs: int = multiprocessing.cpu_count(),
        use_pool: bool = True,
        pbar_refresh_interval: float = 1.0,
        **kwargs,
    ):
        executor_cls = ProcessExecutor if nprocs > 1 else SequentialExecutor
        super().__init__(
            executor_cls=executor_cls,
            func=func,
            nprocs=nprocs,
            use_pool=use_pool,
            pbar_refresh_interval=pbar_refresh_interval,
            **kwargs,
        )


class BoundedProcessExecutor(Executor):
    """
    BoundedProcessExecutor

    Process executor with bounded resource slots. Useful when tasks require
    exclusive access to limited resources (e.g., GPU devices, network ports).

    Parameters:
        func (callable): Function that accepts a resource slot as a keyword argument
        total (int | None): Number of iterations (inferred from list arguments if not specified)
        nprocs (int): Number of worker processes (must equal the number of resource slots)
        use_pool (bool): Whether to use multiprocessing.Pool
        pbar_refresh_interval (float): Progress bar refresh interval
        desc (str | None): Description for progress bar (uses `func.__name__` if not specified)
        disable_pbar (bool): Whether to disable the progress bar

    Example:
        ```python
        def add(a, b, port):
            print(f"{port}: {a} + {b}")
            return a + b

        a = [1, 2, 3, 4]
        b = [5, 6, 7, 8]
        # length of `port` must be equal to `nprocs`
        res = BoundedProcessExecutor(add, nprocs=2).run(a, b, port=[8000, 8001])
        print(res)
        # [6, 8, 10, 12]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nprocs: int = multiprocessing.cpu_count(),
        use_pool: bool = True,
        pbar_refresh_interval: float = 1.0,
        **kwargs,
    ):
        super().__init__(func=func, **kwargs)

        self.nprocs = nprocs if nprocs > 0 else multiprocessing.cpu_count()
        self.use_pool = use_pool
        self.pbar_refresh_interval = pbar_refresh_interval

    def parse(self, *args, **kwargs):
        """parse"""
        # infer the number of expected iterations from args
        if self.total is None:
            for arg in args:
                if isinstance(arg, list):
                    self.total = len(arg)
                    break

        # infer the number of expected iterations from kwargs
        if self.total is None:
            for _, value in kwargs.items():
                if isinstance(value, list):
                    self.total = len(value)
                    break

        assert self.total is not None, "Can not infer the number of expected iterations"
        assert (
            self.total != self.nprocs
        ), "Ensure that `total != nprocs`; otherwise, it will be unclear whether the argument represents a resource. Please use `ProcessExecutor` instead"

        # parse args
        self.dynamic_args = [[] for _ in range(self.total)]
        self.static_args = []
        dynamic_arg_flags = []
        for arg in args:
            if isinstance(arg, list):
                assert len(arg) == self.total, f"{len(arg)} != {self.total}"
                for i, val in enumerate(arg):
                    self.dynamic_args[i].append(val)
                dynamic_arg_flags.append(True)
            else:
                self.static_args.append(arg)
                dynamic_arg_flags.append(False)

        # Assert static arguments precede dynamic arguments
        if len(dynamic_arg_flags) > 1:
            dynamic_arg_flags = np.array(dynamic_arg_flags)
            if (dynamic_arg_flags[:-1] > dynamic_arg_flags[1:]).any():
                msg = ["dynamic" if flag else "static" for flag in dynamic_arg_flags]
                raise RuntimeError(f"Dynamic arguments precede static arguments: {msg}")

        # parse kwargs
        self.process_kwargs = [{} for _ in range(self.nprocs)]
        self.dynamic_kwargs = [{} for _ in range(self.total)]
        self.static_kwargs = {}
        for key, value in kwargs.items():
            if isinstance(value, list):
                if len(value) == self.nprocs:
                    for i, val in enumerate(value):
                        self.process_kwargs[i][key] = val
                else:
                    assert len(value) == self.total, f"{len(value)} != {self.total}"
                    for i, val in enumerate(value):
                        self.dynamic_kwargs[i][key] = val
            else:
                self.static_kwargs[key] = value

        # fix the static args
        self.partial_func = functools.partial(self.func, *self.static_args, **self.static_kwargs)

    def initializer(self, counter):
        """initializer"""
        # Set process index
        global _proc_idx
        with counter.get_lock():
            _proc_idx = counter.value
            counter.value += 1

    def _func_pool(self, args):
        """function when using `multiprocessing.Pool`"""
        # Get process index
        global _proc_idx
        idx = args[2]
        return idx, self.partial_func(*args[0], **args[1], **self.process_kwargs[_proc_idx])

    def _func(self, input_queue, output_queue, counter, proc_idx):
        """function when using `multiprocessing.Process`"""
        while True:
            args = input_queue.get()
            if args is None:
                break

            idx = args[2]
            try:
                result = self.partial_func(*args[0], **args[1], **self.process_kwargs[proc_idx])
                output_queue.put((idx, result, None))
            except Exception as e:
                output_queue.put((idx, None, e))
            with counter.get_lock():
                counter.value += 1

    def run(self, *args, **kwargs):
        """
        run
            - Please ensure that static arguments precede dynamic arguments
            - If the `total` is not specified, it will be inferred from the first list-type parameter
        """
        # parse
        self.parse(*args, **kwargs)

        if self.use_pool:  # using `multiprocessing.Pool`
            # run
            counter = multiprocessing.Value("i", 0)
            ret_list = [None] * self.total
            with multiprocessing.Pool(self.nprocs, self.initializer, (counter,)) as p:
                for idx, result in tqdm.tqdm(
                    p.imap_unordered(self._func_pool, zip(self.dynamic_args, self.dynamic_kwargs, range(self.total))),
                    total=self.total,
                    desc=self.desc,
                    disable=self.disable_pbar,
                ):
                    ret_list[idx] = result
            return ret_list
        else:  # using `multiprocessing.Process`
            # initialize data queue
            input_queue = multiprocessing.Queue()
            output_queue = multiprocessing.Queue()
            for args in zip(self.dynamic_args, self.dynamic_kwargs, range(self.total)):
                input_queue.put(args)
            for _ in range(self.nprocs):
                input_queue.put(None)

            # initialize counter
            counter = multiprocessing.Value("i", 0)

            # run
            procs = []
            for proc_idx in range(self.nprocs):
                p = multiprocessing.Process(target=self._func, args=(input_queue, output_queue, counter, proc_idx))
                procs.append(p)
                p.start()

            # display progress bar
            with tqdm.tqdm(total=self.total, desc=self.desc, disable=self.disable_pbar) as pbar:
                t = threading.Thread(
                    target=update_pbar, args=(procs, counter, pbar, self.pbar_refresh_interval), daemon=True
                )
                t.start()

                # Get output
                ret_list = [None] * self.total
                for _ in range(self.total):
                    idx, result, e = output_queue.get()
                    if e is not None:
                        # Terminate all processes
                        for p in procs:
                            p.terminate()
                        raise e
                    ret_list[idx] = result

                for p in procs:
                    p.join()
                t.join()

            return ret_list


class AutoBoundedProcessExecutor(AutoExecutor):
    """
    Auto BoundedProcessExecutor

    Bounded process executor that automatically falls back to sequential execution when `nprocs=1`.

    Parameters:
        Same as `BoundedProcessExecutor`

    Example:
        ```python
        def add(a, b, port):
            print(f"{port}: {a} + {b}")
            return a + b

        a = [1, 2, 3, 4]
        b = [5, 6, 7, 8]
        # Use BoundedProcessExecutor, length of `port` must be equal to `nprocs`
        res = AutoBoundedProcessExecutor(add, nprocs=2).run(a, b, port=[8000, 8001])
        print(res)
        # [6, 8, 10, 12]

        # Use SequentialExecutor, the type of `port` must be a scalar
        res = AutoBoundedProcessExecutor(add, nprocs=1).run(a, b, port=8000)
        print(res)
        # [6, 8, 10, 12]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nprocs: int = multiprocessing.cpu_count(),
        use_pool: bool = True,
        pbar_refresh_interval: float = 1.0,
        **kwargs,
    ):
        executor_cls = BoundedProcessExecutor if nprocs > 1 else SequentialExecutor
        super().__init__(
            executor_cls=executor_cls,
            func=func,
            nprocs=nprocs,
            use_pool=use_pool,
            pbar_refresh_interval=pbar_refresh_interval,
            **kwargs,
        )


class AsyncExecutor(Executor):
    """
    AsyncExecutor

    Execute async tasks concurrently in a single process using asyncio.

    Parameters:
        func (coroutine function): The async function to execute
        total (int | None): Number of iterations (inferred from list arguments if not specified)
        concurrency (int): Concurrency limit, 0 means no limit (default: 0)
        desc (str | None): Description for progress bar (uses `func.__name__` if not specified)
        disable_pbar (bool): Whether to disable the progress bar

    Example:
        ```python
        async def add(a, b):
            await asyncio.sleep(1)
            return a + b

        a = [1, 2]
        b = [3, 4]
        res = AsyncExecutor(add).run(a, b)
        print(res)
        # [4, 6]
        ```
    """

    def __init__(
        self,
        func: Callable,
        concurrency: int = 0,
        **kwargs,
    ):
        super().__init__(func=func, **kwargs)

        self.concurrency = concurrency

    async def __call__(self, sem, args):
        idx = args[2]
        if sem is None:
            return idx, await self.partial_func(*args[0], **args[1])
        else:
            async with sem:
                return idx, await self.partial_func(*args[0], **args[1])

    async def main(self):
        if self.concurrency > 0:
            sem = asyncio.Semaphore(self.concurrency)
        else:
            sem = None
        tasks = [
            asyncio.create_task(self(sem, args))
            for args in zip(self.dynamic_args, self.dynamic_kwargs, range(self.total))
        ]
        self.ret_list = [None] * self.total
        for task in tqdm.asyncio.tqdm.as_completed(tasks, total=self.total, desc=self.desc, disable=self.disable_pbar):
            idx, result = await task
            self.ret_list[idx] = result

    def run(self, *args, **kwargs):
        """
        run
            - Please ensure that static arguments precede dynamic arguments
            - If the `total` is not specified, it will be inferred from the first list-type parameter
        """
        # parse
        self.parse(*args, **kwargs)

        # run
        asyncio.run(self.main())
        return self.ret_list


class AsyncProcessExecutor(Executor):
    """
    AsyncProcessExecutor

    Execute async tasks across multiple processes using aiomultiprocess.

    Parameters:
        func (coroutine function): The async function to execute
        total (int | None): Number of iterations (inferred from list arguments if not specified)
        nprocs (int): Number of worker processes (default: CPU count)
        concurrency (int): Concurrency limit per process (default: 16)
        desc (str | None): Description for progress bar (uses `func.__name__` if not specified)
        disable_pbar (bool): Whether to disable the progress bar

    Example:
        ```python
        async def add(a, b):
            await asyncio.sleep(1)
            return a + b

        a = [1, 2]
        b = [3, 4]
        res = AsyncProcessExecutor(add).run(a, b)
        print(res)
        # [4, 6]
        ```
    """

    def __init__(
        self,
        func: Callable,
        concurrency: int = 16,
        nprocs: int = multiprocessing.cpu_count(),
        **kwargs,
    ):
        super().__init__(func=func, **kwargs)

        self.concurrency = concurrency
        self.nprocs = nprocs

    async def __call__(self, args):
        return await self.partial_func(*args[0], **args[1])

    async def main(self):
        async with aiomultiprocess.Pool(self.nprocs, childconcurrency=self.concurrency) as p:
            it = p.map(self, zip(self.dynamic_args, self.dynamic_kwargs)).__aiter__()
            self.ret_list = [
                result
                async for result in tqdm.asyncio.tqdm(it, total=self.total, desc=self.desc, disable=self.disable_pbar)
            ]

    def run(self, *args, **kwargs):
        """run - Please ensure that static arguments precede dynamic arguments"""

        # parse
        self.parse(*args, **kwargs)

        # run
        asyncio.run(self.main())
        return self.ret_list


class AutoAsyncProcessExecutor(AutoExecutor):
    """
    Auto AsyncProcessExecutor

    Async process executor that automatically falls back to `AsyncExecutor` when `nprocs=1`.

    Parameters:
        Same as `AsyncProcessExecutor`

    Example:
        ```python
        async def add(a, b):
            await asyncio.sleep(1)
            return a + b

        a = [1, 2]
        b = [3, 4]
        # Use AsyncProcessExecutor
        res = AutoAsyncProcessExecutor(add, nprocs=2).run(a, b)
        print(res)
        # [4, 6]

        # Use AsyncExecutor
        res = AutoAsyncProcessExecutor(add, nprocs=1).run(a, b)
        print(res)
        # [4, 6]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nprocs: int = multiprocessing.cpu_count(),
        **kwargs,
    ):
        executor_cls = AsyncProcessExecutor if nprocs > 1 else AsyncExecutor
        super().__init__(
            executor_cls=executor_cls,
            func=func,
            nprocs=nprocs,
            **kwargs,
        )


class ThreadExecutor(Executor):
    """
    ThreadExecutor

    Execute tasks in parallel using a thread pool. Ideal for I/O-bound tasks.

    Parameters:
        func (callable): The function to execute for each task
        total (int | None): Number of iterations (inferred from list arguments if not specified)
        nworkers (int): Number of worker threads (default: 2)
        desc (str | None): Description for progress bar (uses `func.__name__` if not specified)
        disable_pbar (bool): Whether to disable the progress bar

    Example:
        ```python
        def add(a, b):
            return a + b

        a = [1, 2]
        b = [3, 4]
        res = ThreadExecutor(add).run(a, b)
        print(res)
        # [4, 6]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nworkers: int = 2,
        **kwargs,
    ):
        super().__init__(func=func, **kwargs)

        self.nworkers = nworkers if nworkers > 0 else 2

    def __call__(self, args):
        idx = args[2]
        return idx, self.partial_func(*args[0], **args[1])

    def run(self, *args, **kwargs):
        """
        run
            - Please ensure that static arguments precede dynamic arguments
            - If the `total` is not specified, it will be inferred from the first list-type parameter
        """
        # parse
        self.parse(*args, **kwargs)

        # run
        ret_list = [None] * self.total
        with ThreadPoolExecutor(max_workers=self.nworkers) as p:
            tasks = [p.submit(self, args) for args in zip(self.dynamic_args, self.dynamic_kwargs, range(self.total))]
            for task in tqdm.tqdm(as_completed(tasks), total=self.total, desc=self.desc, disable=self.disable_pbar):
                idx, result = task.result()
                ret_list[idx] = result

        return ret_list


class AutoThreadExecutor(AutoExecutor):
    """
    Auto ThreadExecutor

    Thread pool executor that automatically falls back to sequential execution when `nworkers=1`.

    Parameters:
        Same as `ThreadExecutor`

    Example:
        ```python
        def add(a, b):
            return a + b

        a = [1, 2]
        b = [3, 4]
        # Use ThreadExecutor
        res = AutoThreadExecutor(add, nworkers=2).run(a, b)
        print(res)
        # [4, 6]

        # Use SequentialExecutor
        res = AutoThreadExecutor(add, nworkers=1).run(a, b)
        print(res)
        # [4, 6]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nworkers: int = 2,
        **kwargs,
    ):
        executor_cls = ThreadExecutor if nworkers > 1 else SequentialExecutor
        super().__init__(
            executor_cls=executor_cls,
            func=func,
            nworkers=nworkers,
            **kwargs,
        )


class BatchParallelExecutor(Executor):
    """
    BatchParallelExecutor

    Split data and distribute to processes. Each process calls the function once with a batch of items.

    Parameters:
        func (callable): Function that processes a batch of items (receives lists)
        total (int | None): Number of iterations (inferred from list arguments if not specified)
        nprocs (int): Number of worker processes (default: CPU count)
        pbar_refresh_interval (float): Progress bar refresh interval (default: 1.0s)
        desc (str | None): Description for progress bar (uses `func.__name__` if not specified)
        disable_pbar (bool): Whether to disable the progress bar

    Example:
        ```python
        def add(arr1, arr2):
            return [a + b for a, b in zip(arr1, arr2)]

        a = [1, 2, 3, 4]
        b = [3, 4, 5, 6]
        res = BatchParallelExecutor(add, nprocs=2).run(a, b)
        print(res)
        # [4, 6, 8, 10]

        # use `_counter` argument to display progress bar
        def add(arr1, arr2, _counter=None):
            res = []
            for a, b in zip(arr1, arr2):
                res.append(a + b)
                with _counter.get_lock():
                    _counter.value += 1
            return res

        a = [1, 2, 3, 4]
        b = [3, 4, 5, 6]
        res = BatchParallelExecutor(add, nprocs=2).run(a, b)
        print(res)
        # [4, 6, 8, 10]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nprocs: int = multiprocessing.cpu_count(),
        pbar_refresh_interval: float = 1.0,
        **kwargs,
    ):
        super().__init__(func=func, **kwargs)

        self.nprocs = nprocs if nprocs > 0 else multiprocessing.cpu_count()
        self.pbar_refresh_interval = pbar_refresh_interval

    def parse(self, *args, **kwargs):
        """parse"""
        # infer the number of expected iterations from args
        if self.total is None:
            for arg in args:
                if isinstance(arg, list):
                    self.total = len(arg)
                    break

        # infer the number of expected iterations from kwargs
        if self.total is None:
            for _, value in kwargs.items():
                if isinstance(value, list):
                    self.total = len(value)
                    break

        assert self.total is not None, "Can not infer the number of expected iterations"
        if self.total == self.nprocs:
            print(
                "Warning: When resource arguments are provided, please ensure that `total != nprocs`; otherwise, it will be ambiguous whether the argument represents a resource or not"
            )

        # split tasks
        indices = np.linspace(0, self.total, self.nprocs + 1).astype("int32")

        # parse args
        self.dynamic_args = [[] for _ in range(self.nprocs)]
        self.static_args = []
        dynamic_arg_flags = []
        for arg in args:
            if isinstance(arg, list):
                assert (
                    len(arg) == self.total or len(arg) == self.nprocs
                ), f"{len(arg)} != {self.total} and {len(arg)} != {self.nprocs}"
                if len(arg) == self.total:
                    for i in range(self.nprocs):
                        self.dynamic_args[i].append(arg[indices[i] : indices[i + 1]])
                else:
                    for i in range(self.nprocs):
                        self.dynamic_args[i].append(arg[i])
                dynamic_arg_flags.append(True)
            else:
                self.static_args.append(arg)
                dynamic_arg_flags.append(False)

        # Assert static arguments precede dynamic arguments
        if len(dynamic_arg_flags) > 1:
            dynamic_arg_flags = np.array(dynamic_arg_flags)
            if (dynamic_arg_flags[:-1] > dynamic_arg_flags[1:]).any():
                msg = ["dynamic" if flag else "static" for flag in dynamic_arg_flags]
                raise RuntimeError(f"Dynamic arguments precede static arguments: {msg}")

        # parse kwargs
        self.dynamic_kwargs = [{} for _ in range(self.nprocs)]
        self.static_kwargs = {}
        for key, value in kwargs.items():
            if isinstance(value, list):
                assert (
                    len(value) == self.total or len(value) == self.nprocs
                ), f"{len(value)} != {self.total} or {len(value)} != {self.nprocs}"
                if len(value) == self.total:
                    for i in range(self.nprocs):
                        self.dynamic_kwargs[i][key] = value[indices[i] : indices[i + 1]]
                else:
                    for i in range(self.nprocs):
                        self.dynamic_kwargs[i][key] = value[i]
            else:
                self.static_kwargs[key] = value

        # fix the static args
        self.partial_func = functools.partial(self.func, *self.static_args, **self.static_kwargs)

    def __call__(self, dynamic_args, dynamic_kwargs, results_dict, idx):
        res = self.partial_func(*dynamic_args, **dynamic_kwargs)
        results_dict[idx] = res

    def run(self, *args, **kwargs):
        """
        run
            - Please ensure that static arguments precede dynamic arguments
            - If the `total` is not specified, it will be inferred from the first list-type parameter
        """
        # parse
        self.parse(*args, **kwargs)

        # run
        procs = []
        manager = multiprocessing.Manager()
        results_dict = manager.dict()

        # check if function has `_counter` args
        params = inspect.signature(self.func).parameters
        has_counter = "_counter" in params

        if has_counter:
            counter = multiprocessing.Value("i", 0)
            for i in range(self.nprocs):
                p = multiprocessing.Process(
                    target=self,
                    args=(
                        self.dynamic_args[i],
                        {**self.dynamic_kwargs[i], "_counter": counter},
                        results_dict,
                        i,
                    ),
                )
                procs.append(p)
                p.start()

            # display progress bar
            with tqdm.tqdm(total=self.total, desc=self.desc, disable=self.disable_pbar) as pbar:
                t = threading.Thread(
                    target=update_pbar, args=(procs, counter, pbar, self.pbar_refresh_interval), daemon=True
                )
                t.start()

                for p in procs:
                    p.join()
                t.join()

            ret_list = [results_dict[idx] for idx in range(self.nprocs)]
        else:
            for i in range(self.nprocs):
                p = multiprocessing.Process(
                    target=self,
                    args=(
                        self.dynamic_args[i],
                        self.dynamic_kwargs[i],
                        results_dict,
                        i,
                    ),
                )
                procs.append(p)
                p.start()

            for p in procs:
                p.join()

            ret_list = [results_dict[idx] for idx in range(self.nprocs)]

        # flatten the ret_list from 2d to 1d
        ret_list = [_ for sub_ret_list in ret_list for _ in sub_ret_list]

        return ret_list


class AutoBatchParallelExecutor(AutoExecutor):
    """
    Auto BatchParallelExecutor

    Batch parallel executor that automatically falls back to using the original function directly when `nprocs=1`.

    Parameters:
        Same as `BatchParallelExecutor`

    Example:
        ```python
        def add(arr1, arr2):
            return [a + b for a, b in zip(arr1, arr2)]

        a = [1, 2, 3, 4]
        b = [3, 4, 5, 6]
        # Use BatchParallelExecutor
        res = AutoBatchParallelExecutor(add, nprocs=2).run(a, b)
        print(res)
        # [4, 6, 8, 10]

        # Use original function
        res = AutoBatchParallelExecutor(add, nprocs=1).run(a, b)
        print(res)
        # [4, 6, 8, 10]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nprocs: int = multiprocessing.cpu_count(),
        **kwargs,
    ):
        executor_cls = BatchParallelExecutor if nprocs > 1 else None
        super().__init__(
            executor_cls=executor_cls,
            func=func,
            nprocs=nprocs,
            **kwargs,
        )


class TaskParallelExecutor(BatchParallelExecutor):
    """
    TaskParallelExecutor

    Split data and distribute to processes. Each process calls the function once per item.

    Parameters:
        func (callable): Function that processes a single item
        total (int | None): Number of iterations (inferred from list arguments if not specified)
        nprocs (int): Number of worker processes (default: CPU count)
        pbar_refresh_interval (float): Progress bar refresh interval (default: 1.0s)
        desc (str | None): Description for progress bar (uses `func.__name__` if not specified)
        disable_pbar (bool): Whether to disable the progress bar

    Example:
        ```python
        def add(a, b):
            return a + b

        a = [1, 2, 3, 4]
        b = [3, 4, 5, 6]
        res = TaskParallelExecutor(add, nprocs=2).run(a, b)
        print(res)
        # [4, 6, 8, 10]
        ```
    """

    def __init__(
        self,
        func: Callable,
        **kwargs,
    ):
        # Save original func name before wrapping
        if "desc" not in kwargs or kwargs.get("desc") is None:
            kwargs["desc"] = func.__name__
        func = SequentialExecutor(func).run
        super().__init__(func=func, **kwargs)

    def run(self, *args, **kwargs):
        """
        run
            - Please ensure that static arguments precede dynamic arguments
            - If the `total` is not specified, it will be inferred from the first list-type parameter
        """
        # parse
        self.parse(*args, **kwargs)

        # run
        procs = []
        manager = multiprocessing.Manager()
        results_dict = manager.dict()

        counter = multiprocessing.Value("i", 0)
        for i in range(self.nprocs):
            p = multiprocessing.Process(
                target=self,
                args=(
                    self.dynamic_args[i],
                    {**self.dynamic_kwargs[i], "_counter": counter},
                    results_dict,
                    i,
                ),
            )
            procs.append(p)
            p.start()

        # display progress bar
        with tqdm.tqdm(total=self.total, desc=self.desc, disable=self.disable_pbar) as pbar:
            t = threading.Thread(
                target=update_pbar, args=(procs, counter, pbar, self.pbar_refresh_interval), daemon=True
            )
            t.start()

            for p in procs:
                p.join()
            t.join()

        ret_list = [results_dict[idx] for idx in range(self.nprocs)]

        # flatten the ret_list from 2d to 1d
        ret_list = [_ for sub_ret_list in ret_list for _ in sub_ret_list]

        return ret_list


class AutoTaskParallelExecutor(AutoExecutor):
    """
    Auto TaskParallelExecutor

    Task parallel executor that automatically falls back to sequential execution when `nprocs=1`.

    Parameters:
        Same as `TaskParallelExecutor`

    Example:
        ```python
        def add(a, b):
            return a + b

        a = [1, 2, 3, 4]
        b = [3, 4, 5, 6]
        # Use TaskParallelExecutor
        res = AutoTaskParallelExecutor(add, nprocs=2).run(a, b)
        print(res)
        # [4, 6, 8, 10]

        # Use SequentialExecutor
        res = AutoTaskParallelExecutor(add, nprocs=1).run(a, b)
        print(res)
        # [4, 6, 8, 10]
        ```
    """

    def __init__(
        self,
        func: Callable,
        nprocs: int = multiprocessing.cpu_count(),
        **kwargs,
    ):
        executor_cls = TaskParallelExecutor if nprocs > 1 else SequentialExecutor
        super().__init__(
            executor_cls=executor_cls,
            func=func,
            nprocs=nprocs,
            **kwargs,
        )
