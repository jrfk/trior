import math

import pytest
import trio
import trior


@pytest.fixture(params=[trio, trior], ids=["trio", "trior"])
def api(request):
    return request.param


def test_capacity_resize_and_accounting(api):
    for value, error in [(-1, ValueError), (1.0, TypeError), (math.nan, TypeError)]:
        with pytest.raises(error):
            api.CapacityLimiter(value)

    limit = api.CapacityLimiter(1)
    limit.acquire_on_behalf_of_nowait("a")
    with pytest.raises(RuntimeError):
        limit.acquire_on_behalf_of_nowait("a")
    with pytest.raises(api.WouldBlock):
        limit.acquire_on_behalf_of_nowait("b")
    with pytest.raises(RuntimeError):
        limit.release_on_behalf_of("b")
    limit.total_tokens = 0
    assert limit.available_tokens == -1
    limit.total_tokens = math.inf
    limit.acquire_on_behalf_of_nowait("b")
    snapshot = limit.statistics()
    limit.release_on_behalf_of("a")
    limit.release_on_behalf_of("b")
    assert snapshot.borrowed_tokens == 2
    assert snapshot.total_tokens == math.inf
    assert set(snapshot.borrowers) == {"a", "b"}
    assert snapshot.tasks_waiting == limit.borrowed_tokens == 0


def test_capacity_task_ownership(api):
    async def main():
        limit = api.CapacityLimiter(2)

        async def child():
            with pytest.raises(RuntimeError):
                limit.release()
            async with limit:
                assert limit.borrowed_tokens == 2

        async with limit as entered:
            assert entered is None
            with pytest.raises(RuntimeError):
                await limit.acquire()
            async with api.open_nursery() as nursery:
                nursery.start_soon(child)
        assert limit.borrowed_tokens == 0

    api.run(main)


def test_capacity_fifo_cancel_and_resize(api):
    async def main():
        limit = api.CapacityLimiter(0)
        order = []
        scopes = []

        async def waiter(i):
            with api.CancelScope() as scope:
                scopes.append(scope)
                await limit.acquire_on_behalf_of(i)
                try:
                    order.append(i)
                    await api.sleep(0)
                finally:
                    limit.release_on_behalf_of(i)

        async with api.open_nursery() as nursery:
            for i in range(4):
                nursery.start_soon(waiter, i)
                while limit.statistics().tasks_waiting != i + 1:
                    await api.sleep(0)
            scopes[0].cancel()
            limit.total_tokens = 1
            scopes[1].cancel()
            with pytest.raises(api.WouldBlock):
                limit.acquire_on_behalf_of_nowait("late")
        assert order == [1, 2, 3]
        assert limit.statistics().tasks_waiting == limit.borrowed_tokens == 0

    api.run(main)
