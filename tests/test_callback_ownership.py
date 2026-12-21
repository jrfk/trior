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
