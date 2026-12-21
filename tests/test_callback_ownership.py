import subprocess
import sys
import textwrap

import pytest
import trio
import trior


@pytest.fixture(params=[trio, trior])
def api(request):
    return request.param


@pytest.mark.parametrize("abandon", [False, True])
def test_sync_callback_owner(api, abandon):
    async def main():
        lock = api.Lock()

        def worker():
            with pytest.raises(api.WouldBlock if abandon else RuntimeError):
                api.from_thread.run_sync(fn=lock.acquire_nowait)

        async with lock:
            await api.to_thread.run_sync(worker, abandon_on_cancel=abandon)

    api.run(main)


def test_async_callback_ownership_and_abandonment(api):
    code = f"""
        import {api.__name__} as api

        async def main():
            lock = api.Lock()

            def worker():
                try:
                    api.from_thread.run(afn=lock.acquire)
                except RuntimeError:
                    return True

            async with lock:
                assert await api.to_thread.run_sync(worker)

            started, resume, finished = api.Event(), api.Event(), api.Event()

            async def callback():
                started.set()
                await resume.wait()
                finished.set()

            async def host():
                await api.to_thread.run_sync(
                    api.from_thread.run, callback, abandon_on_cancel=True
                )

            async with api.open_nursery() as nursery:
                nursery.start_soon(host)
                await started.wait()
                nursery.cancel_scope.cancel()
            resume.set()
            await finished.wait()

        api.run(main)
    """
    subprocess.run([sys.executable, "-c", textwrap.dedent(code)], check=True, timeout=8)
