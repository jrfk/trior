import contextvars
import socket
import threading

import pytest
import trio
import trior


@pytest.fixture(params=[trio, trior], ids=["trio", "trior"])
def api(request):
    return request.param


def test_worker_result_name_and_isolated_context(api):
    marker = contextvars.ContextVar("marker")
    caller = threading.get_ident()

    def worker(a, b):
        assert threading.get_ident() != caller
        assert threading.current_thread().name == "context-worker"
        assert marker.get() == "parent"
        marker.set("worker")
        return a + b

    async def main():
        marker.set("parent")
        assert await api.to_thread.run_sync(worker, 3, 4, thread_name="context-worker") == 7
        assert marker.get() == "parent"

    api.run(main)


def test_worker_exception_and_async_callable(api):
    error = ValueError("worker failed")

    def fail():
        raise error

    async def async_fn():
        return 1

    async def main():
        with pytest.raises(ValueError) as caught:
            await api.to_thread.run_sync(fail)
        assert caught.value is error
        with pytest.raises(TypeError):
            await api.to_thread.run_sync(async_fn)

    api.run(main)


def test_cancel_before_start(api):
    calls = []

    async def main():
        with api.CancelScope() as scope:
            scope.cancel()
            await api.to_thread.run_sync(calls.append, True)
        assert scope.cancelled_caught
        assert not calls

    api.run(main)


class RecordingLimiter:
    def __init__(self, api):
        self.api = api
        self.caller = threading.get_ident()
        self.released = api.Event()
        self.borrower = None

    async def acquire_on_behalf_of(self, borrower):
        assert threading.get_ident() == self.caller
        await self.api.lowlevel.checkpoint()
        assert self.borrower is None
        self.borrower = borrower

    def release_on_behalf_of(self, borrower):
        assert threading.get_ident() == self.caller
        assert self.borrower is borrower
        self.borrower = None
        self.released.set()


@pytest.mark.parametrize("abandon", [False, True])
def test_cancel_after_worker_starts(api, abandon):
    # Socket readiness gives an ordered notification from the worker. Keep the
    # worker parked until the cancellation request has reached the waiting task.
    reader, writer = socket.socketpair()
    finish = threading.Event()

    def worker():
        writer.sendall(b"1")
        assert finish.wait(5)
        return "result"

    async def main():
        limiter = RecordingLimiter(api)
        done = api.Event()
        returned = []

        async def child(*, task_status):
            with api.CancelScope() as scope:
                task_status.started(scope)
                returned.append(await api.to_thread.run_sync(
                    worker, abandon_on_cancel=abandon, limiter=limiter,
                ))
                await api.lowlevel.checkpoint()
            assert scope.cancelled_caught
            done.set()

        async with api.open_nursery() as nursery:
            scope = await nursery.start(child)
            await api.lowlevel.wait_readable(reader)
            assert reader.recv(1) == b"1"
            scope.cancel()
            if abandon:
                await done.wait()
                assert returned == []
            assert limiter.borrower is not None
            finish.set()
            await done.wait()
            await limiter.released.wait()
        assert returned == ([] if abandon else ["result"])

    with reader, writer:
        try:
            api.run(main)
        finally:
            finish.set()


def test_limiter_wait_can_be_cancelled_without_starting_worker(api):
    async def main():
        limiter = api.to_thread.current_default_thread_limiter()
        limiter.total_tokens = 1
        owner = object()
        await limiter.acquire_on_behalf_of(owner)
        calls = []
        try:
            async with api.open_nursery() as nursery:
                async def waiter(*, task_status):
                    with api.CancelScope() as scope:
                        task_status.started(scope)
                        await api.to_thread.run_sync(calls.append, True)
                    assert scope.cancelled_caught

                scope = await nursery.start(waiter)
                await api.lowlevel.checkpoint()
                scope.cancel()
        finally:
            limiter.release_on_behalf_of(owner)
        assert not calls
        assert await api.to_thread.run_sync(lambda: 42) == 42
        return limiter

    first = api.run(main)
    second = api.run(main)
    assert first is not second


def test_worker_wakes_otherwise_idle_run(api):
    # The only source of readiness is the worker completing. A subprocess
    # timeout catches missing wakeups without adding a timer to the async run.
    import subprocess
    import sys
    import textwrap

    code = textwrap.dedent(f"""
        import time
        import {api.__name__} as api

        def worker():
            time.sleep(0.03)
            return 42

        async def main():
            assert await api.to_thread.run_sync(worker) == 42

        api.run(main)
    """)
    subprocess.run([sys.executable, "-c", code], check=True, timeout=5)


def test_limiter_release_error_chains_worker_error(api):
    worker_error = ValueError("work failed")

    def fail():
        raise worker_error

    async def main():
        class BrokenLimiter(RecordingLimiter):
            def release_on_behalf_of(self, borrower):
                super().release_on_behalf_of(borrower)
                raise RuntimeError("release failed")

        with pytest.raises(RuntimeError, match="release failed") as caught:
            await api.to_thread.run_sync(fail, limiter=BrokenLimiter(api))
        assert caught.value.__context__ is worker_error

    api.run(main)


def test_abandoned_worker_can_outlive_run(api):
    reader, writer = socket.socketpair()
    finish = threading.Event()
    finished = threading.Event()
    calls = []

    def worker():
        writer.sendall(b"1")
        try:
            assert finish.wait(5)
        finally:
            finished.set()

    async def main():
        limiter = RecordingLimiter(api)

        async def child(*, task_status):
            with api.CancelScope() as scope:
                task_status.started(scope)
                await api.to_thread.run_sync(worker, abandon_on_cancel=True, limiter=limiter)
                calls.append("resumed")
            assert scope.cancelled_caught

        async with api.open_nursery() as nursery:
            scope = await nursery.start(child)
            await api.lowlevel.wait_readable(reader)
            scope.cancel()
        return limiter

    with reader, writer:
        try:
            limiter = api.run(main)
            assert not finished.is_set()
        finally:
            finish.set()
        assert finished.wait(5)
    # A fresh run must not receive a completion belonging to the old run.
    assert api.run(api.to_thread.run_sync, lambda: "fresh") == "fresh"
    assert not limiter.released.is_set()
    assert not calls
