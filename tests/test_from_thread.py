from concurrent.futures import ThreadPoolExecutor
import contextvars
import socket
import subprocess
import sys
import textwrap
import threading

import pytest
import trio
import trior


@pytest.fixture(params=[trio, trior], ids=["trio", "trior"])
def api(request):
    return request.param


def test_callback_context_and_reuse(api):
    marker = contextvars.ContextVar("marker")
    caller = threading.get_ident()

    def callback(x, y):
        assert threading.get_ident() == caller
        assert marker.get() == "worker"
        assert api.current_time() > 0
        marker.set("callback")
        return x + y

    def worker(value):
        assert threading.get_ident() != caller
        assert marker.get() == value
        marker.set("worker")
        for _ in range(3):
            assert api.from_thread.run_sync(callback, value, 1) == value + 1
            assert marker.get() == "worker"

    async def main():
        for value in range(3):
            marker.set(value)
            await api.to_thread.run_sync(worker, value)
            assert marker.get() == value

    api.run(main)


def test_callback_failure_does_not_break_worker(api):
    error = ValueError("callback failed")

    def fail():
        raise error

    async def async_fn():
        pass

    def worker():
        with pytest.raises(ValueError) as caught:
            api.from_thread.run_sync(fail)
        assert caught.value is error
        with pytest.raises(TypeError):
            api.from_thread.run_sync(async_fn)
        assert api.from_thread.run_sync(str, 42) == "42"

    api.run(api.to_thread.run_sync, worker)


def test_reject_call_outside_worker(api):
    with pytest.raises(RuntimeError):
        api.from_thread.run_sync(int)

    async def main():
        with pytest.raises(RuntimeError):
            api.from_thread.run_sync(int)

    api.run(main)


def test_idle_loop_wakes_for_callback(api):
    code = textwrap.dedent(f"""
        import {api.__name__} as api
        import time

        def worker():
            time.sleep(0.03)
            return api.from_thread.run_sync(int, "42")

        assert api.run(api.to_thread.run_sync, worker) == 42
    """)
    subprocess.run([sys.executable, "-c", code], check=True, timeout=5)


def test_callback_after_shutdown(api):
    reader, writer = socket.socketpair()
    release = threading.Event()
    done = threading.Event()
    errors = []

    def worker():
        writer.sendall(b"!")
        try:
            assert release.wait(5)
            api.from_thread.run_sync(int)
        except BaseException as exc:
            errors.append(exc)
        finally:
            done.set()

    async def main():
        async def child():
            await api.to_thread.run_sync(worker, abandon_on_cancel=True)

        async with api.open_nursery() as nursery:
            nursery.start_soon(child)
            await api.lowlevel.wait_readable(reader)
            nursery.cancel_scope.cancel()

    with reader, writer:
        try:
            api.run(main)
        finally:
            release.set()
        assert done.wait(5)
    assert len(errors) == 1
    assert isinstance(errors[0], api.RunFinishedError)


def test_worker_can_drop_but_not_use_runtime():
    from trior._native import Runtime

    # Even when the final reference dies off-loop (e.g. via cyclic GC),
    # destruction must not trigger PyO3's unraisable exception hook.
    errors = []
    owners = [Runtime()]

    def drop_runtime():
        runtime = owners.pop()
        with pytest.raises(RuntimeError, match="another thread"):
            runtime.current_time()
        del runtime

    old_hook = sys.unraisablehook
    try:
        sys.unraisablehook = errors.append
        with ThreadPoolExecutor(1) as pool:
            pool.submit(drop_runtime).result(timeout=5)
    finally:
        sys.unraisablehook = old_hook
    assert not owners
    assert not errors


def test_watcher_services_callback_after_abandonment():
    # The cancelled caller has exited. Only the cleanup watcher owns the
    # worker socket, and the script must finish without a timer on the loop.
    code = textwrap.dedent("""
        import threading
        import trior

        release = threading.Event()
        started = trior.Event()
        finished = trior.Event()

        def worker():
            trior.from_thread.run_sync(started.set)
            assert release.wait(3)
            trior.from_thread.run_sync(finished.set)

        async def caller():
            await trior.to_thread.run_sync(worker, abandon_on_cancel=True)

        async def main():
            async with trior.open_nursery() as nursery:
                nursery.start_soon(caller)
                await started.wait()
                nursery.cancel_scope.cancel()
            release.set()
            await finished.wait()

        trior.run(main)
    """)
    subprocess.run([sys.executable, "-c", code], check=True, timeout=6)
