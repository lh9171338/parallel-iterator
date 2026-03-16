# -*- encoding: utf-8 -*-
"""
@File    :   test_executor.py
@Time    :   2024/03/14 13:29:51
@Author  :   lihao57
@Version :   1.0
@Contact :   lihao57@baidu.com
"""


import unittest
import asyncio
import sys
import time

sys.path.append("..")
from parallel_iterator.executor import (
    SequentialExecutor,
    ProcessExecutor,
    AutoProcessExecutor,
    BoundedProcessExecutor,
    AutoBoundedProcessExecutor,
    ThreadExecutor,
    AutoThreadExecutor,
    AsyncExecutor,
    AsyncProcessExecutor,
    AutoAsyncProcessExecutor,
    TaskParallelExecutor,
    BatchParallelExecutor,
    AutoTaskParallelExecutor,
    AutoBatchParallelExecutor,
)


class TestExecutor(unittest.TestCase):
    """Test Executor"""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.a = [i for i in range(10)]
        self.b = [i for i in range(10)]
        self.t = [5 if i == 0 else 1 for i in range(10)]
        self.res = [i + j for i, j in zip(self.a, self.b)]
        self.disable_pbar = False

    @staticmethod
    def process(a, b, t, opt="+"):
        """process"""
        time.sleep(t)
        if opt == "+":
            return a + b
        else:
            return a - b

    @staticmethod
    def bounded_process(a, b, t, opt="+", port=8000):
        """resource slot process"""
        time.sleep(t)
        print(f"{port}: {a} {opt} {b}")
        if opt == "+":
            return a + b
        else:
            return a - b

    @staticmethod
    def process_batch(a_list, b_list, t_list, opt="+"):
        """process batch"""
        res_list = []
        for a, b, t in zip(a_list, b_list, t_list):
            time.sleep(t)
            if opt == "+":
                res = a + b
            else:
                res = a - b
            res_list.append(res)
        return res_list

    @staticmethod
    def process_batch_v2(a_list, b_list, t_list, opt="+", _counter=None):
        """process batch"""
        res_list = []
        for a, b, t in zip(a_list, b_list, t_list):
            time.sleep(t)
            if opt == "+":
                res = a + b
            else:
                res = a - b
            res_list.append(res)
            if _counter is not None:
                with _counter.get_lock():
                    _counter.value += 1
        return res_list

    @staticmethod
    async def async_process(a, b, t, opt="+"):
        """async process"""
        await asyncio.sleep(t)
        if opt == "+":
            return a + b
        else:
            return a - b

    def test_sequential_executor(self):
        """test sequential executor"""
        ret_list = SequentialExecutor(self.process, disable_pbar=self.disable_pbar).run(self.a, self.b, self.t, opt="+")
        self.assertEqual(ret_list, self.res)
        exception = None
        try:
            ret_list = SequentialExecutor(self.process, disable_pbar=self.disable_pbar).run(self.a, self.b, self.t, "+")
        except Exception as e:
            exception = e
            print(e)
        self.assertIsInstance(exception, RuntimeError)

    def test_process_executor(self):
        """test process executor"""
        ret_list = ProcessExecutor(self.process, nprocs=10, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)
        ret_list = ProcessExecutor(self.process, nprocs=10, use_pool=False, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

    def test_auto_process_executor(self):
        """test auto process executor"""
        ret_list = AutoProcessExecutor(self.process, nprocs=10, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)
        ret_list = AutoProcessExecutor(self.process, nprocs=10, use_pool=False, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)
        ret_list = AutoProcessExecutor(self.process, nprocs=1, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

    def test_bounded_process_executor(self):
        """test bounded process executor"""
        ret_list = BoundedProcessExecutor(self.bounded_process, nprocs=2, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+", port=[8000, 8001]
        )
        self.assertEqual(ret_list, self.res)
        ret_list = BoundedProcessExecutor(
            self.bounded_process, nprocs=2, use_pool=False, disable_pbar=self.disable_pbar
        ).run(self.a, self.b, self.t, opt="+", port=[8000, 8001])
        self.assertEqual(ret_list, self.res)

        exception = None
        try:
            ret_list = BoundedProcessExecutor(
                self.bounded_process, nprocs=len(self.a), disable_pbar=self.disable_pbar
            ).run(self.a, self.b, self.t, opt="+", port=list(range(8000, 8000 + len(self.a))))
        except Exception as e:
            exception = e
            print(e)
        self.assertIsInstance(exception, AssertionError)

    def test_auto_bounded_process_executor(self):
        """test auto bounded process executor"""
        ret_list = AutoBoundedProcessExecutor(self.bounded_process, nprocs=2, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+", port=[8000, 8001]
        )
        self.assertEqual(ret_list, self.res)
        ret_list = AutoBoundedProcessExecutor(
            self.bounded_process, nprocs=2, use_pool=False, disable_pbar=self.disable_pbar
        ).run(self.a, self.b, self.t, opt="+", port=[8000, 8001])
        self.assertEqual(ret_list, self.res)
        ret_list = AutoBoundedProcessExecutor(self.bounded_process, nprocs=1, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+", port=8000
        )
        self.assertEqual(ret_list, self.res)

    def test_thread_executor(self):
        """test thread executor"""
        ret_list = ThreadExecutor(self.process, nworkers=2, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

    def test_auto_thread_executor(self):
        """test auto thread executor"""
        ret_list = AutoThreadExecutor(self.process, nworkers=2, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)
        ret_list = AutoThreadExecutor(self.process, nworkers=1, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

    def test_async_executor(self):
        """test async executor"""
        ret_list = AsyncExecutor(self.async_process, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

    def test_async_process_executor(self):
        """test async process executor"""
        ret_list = AsyncProcessExecutor(self.async_process, nprocs=10, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

    def test_auto_async_process_executor(self):
        """test auto async process executor"""
        ret_list = AutoAsyncProcessExecutor(self.async_process, nprocs=10, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)
        ret_list = AutoAsyncProcessExecutor(self.async_process, nprocs=1, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

    def test_task_parallel_executor(self):
        """test task parallel executor (single task function)"""
        ret_list = TaskParallelExecutor(self.process, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

        ret_list = TaskParallelExecutor(self.process, nprocs=len(self.a), disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

        exception = None
        try:
            ret_list = TaskParallelExecutor(self.process, disable_pbar=self.disable_pbar).run(
                self.a, self.b, self.t, "+"
            )
        except Exception as e:
            exception = e
            print(e)
        self.assertIsInstance(exception, RuntimeError)

    def test_batch_parallel_executor(self):
        """test batch parallel executor (batch task function)"""
        ret_list = BatchParallelExecutor(self.process_batch, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

        ret_list = BatchParallelExecutor(self.process_batch_v2, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

        exception = None
        try:
            ret_list = BatchParallelExecutor(self.process_batch, disable_pbar=self.disable_pbar).run(
                self.a, self.b, self.t, "+"
            )
        except Exception as e:
            exception = e
            print(e)
        self.assertIsInstance(exception, RuntimeError)

    def test_auto_task_parallel_executor(self):
        """test auto task parallel executor"""
        ret_list = AutoTaskParallelExecutor(self.process, nprocs=2, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)
        ret_list = AutoTaskParallelExecutor(self.process, nprocs=1, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

    def test_auto_batch_parallel_executor(self):
        """test auto batch parallel executor"""
        ret_list = AutoBatchParallelExecutor(self.process_batch, nprocs=2, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)
        ret_list = AutoBatchParallelExecutor(self.process_batch, nprocs=1, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)

        ret_list = AutoBatchParallelExecutor(self.process_batch_v2, nprocs=2, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)
        ret_list = AutoBatchParallelExecutor(self.process_batch_v2, nprocs=1, disable_pbar=self.disable_pbar).run(
            self.a, self.b, self.t, opt="+"
        )
        self.assertEqual(ret_list, self.res)


if __name__ == "__main__":
    unittest.main()
