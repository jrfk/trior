import contextvars
import gc
import select
import subprocess
import sys
import textwrap
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor

import pytest
import trio
import trior


@pytest.fixture(params=[trio, trior])
def api(request):
    return request.param


def test_token_lifetime(api):
    get = api.lowlevel.current_trio_token
    with pytest.raises(RuntimeError):
        get()

    async def main():
        token = get()
        assert isinstance(token, api.lowlevel.TrioToken)
        assert get() is token
        with pytest.raises(RuntimeError):
            api.from_thread.run_sync(int, trio_token=token)
        return token

    token = api.run(main)
    assert api.run(main) is not token
    for call, fn in [(api.from_thread.run_sync, int), (api.from_thread.run, main)]:
        with pytest.raises(api.RunFinishedError):
            call(fn, trio_token=token)


def test_external_context_and_concurrency(api):
    marker = contextvars.ContextVar("marker")
    owner = threading.get_ident()

    async def main():
        token = api.lowlevel.current_trio_token()
        marker.set("main")
        gate = api.Event()
        entered = set()

        def read(i):
            assert threading.get_ident() == owner
            assert api.lowlevel.current_trio_token() is token
            assert marker.get() == i
            marker.set("changed")
            return i

        async def wait(i):
            entered.add(i)
            if len(entered) == 8:
                gate.set()
            await gate.wait()
            return read(i)

        def worker(i):
            marker.set(i)
            assert api.from_thread.run_sync(read, i, trio_token=token) == i
            with pytest.raises(ZeroDivisionError):
                api.from_thread.run_sync(lambda: 1 / 0, trio_token=token)
            assert api.from_thread.run(wait, i, trio_token=token) == i
            assert marker.get() == i

        futures = [pool.submit(worker, i) for i in range(8)]
        for future in futures:
            await api.to_thread.run_sync(future.result, 5)
        assert marker.get() == "main"

    with ThreadPoolExecutor(max_workers=8) as pool:
        api.run(main)


def test_shutdown_during_external_call(api):
    # Bound the entire run, including joining a blocked caller.
    code = f"""
        import {api.__name__} as api
        import threading

        outcomes = []

        async def callback(event):
            event.set()
            await api.sleep_forever()

        def worker(token, event):
            try:
                api.from_thread.run(callback, event, trio_token=token)
            except api.Cancelled:
                outcomes.append("cancelled")

        async def main():
            event = api.Event()
            thread = threading.Thread(target=worker, args=(api.lowlevel.current_trio_token(), event))
            thread.start()
            await event.wait()
            return thread

        api.run(main).join()
        assert outcomes == ["cancelled"]
    """
    subprocess.run([sys.executable, "-c", textwrap.dedent(code)], timeout=8, check=True)


def test_queued_call_at_shutdown():
    async def main():
        token = trior.lowlevel.current_trio_token()
        future = pool.submit(trior.from_thread.run_sync, int, trio_token=token)
        # Confirm admission without giving the loop a chance to dispatch.
        assert select.select([token._reader], [], [], 3)[0]
        return future

    with ThreadPoolExecutor() as pool:
        future = trior.run(main)
        with pytest.raises(trior.RunFinishedError):
            future.result(timeout=3)


def test_worker_can_supply_explicit_token(api):
    async def fail():
        await api.lowlevel.checkpoint()
        raise ValueError("from callback")

    def worker(token):
        with pytest.raises(ValueError, match="from callback"):
            api.from_thread.run(fail, trio_token=token)
        assert api.from_thread.run_sync(int, "42", trio_token=token) == 42
        assert api.from_thread.run_sync(int, "7") == 7

    async def main():
        await api.to_thread.run_sync(worker, api.lowlevel.current_trio_token())

    api.run(main)


def test_closed_tokens_release_sockets():
    async def main():
        return trior.lowlevel.current_trio_token()

    tokens = [trior.run(main) for _ in range(20)]
    for token in tokens:
        assert token._reader.fileno() == token._writer.fileno() == -1


def test_token_does_not_pin_first_context(api):
    class Payload:
        pass

    marker = contextvars.ContextVar("payload")

    def capture():
        obj = Payload()
        reset = marker.set(obj)
        try:
            return api.lowlevel.current_trio_token(), weakref.ref(obj)
        finally:
            marker.reset(reset)

    async def main():
        token, ref = capture()
        await api.lowlevel.checkpoint()
        gc.collect()
        assert ref() is None
        assert token is api.lowlevel.current_trio_token()

    api.run(main)


def test_explicit_token_with_copied_context(api):
    marker = contextvars.ContextVar("tag")

    async def read():
        await api.lowlevel.checkpoint()
        return marker.get()

    def worker(token):
        assert marker.get() == "host"
        marker.set("worker")
        assert api.from_thread.run_sync(marker.get, trio_token=token) == "worker"
        assert api.from_thread.run(read, trio_token=token) == "worker"

    async def main():
        marker.set("host")
        token = api.lowlevel.current_trio_token()
        future = pool.submit(contextvars.copy_context().run, worker, token)
        await api.to_thread.run_sync(future.result, 5)
        assert marker.get() == "host"

    with ThreadPoolExecutor(1) as pool:
        api.run(main)
