"""Worker cancellation compared with Trio 0.35."""

import threading
import time

import pytest
import trio
import trior


@pytest.fixture(params=[trio, trior], ids=["trio", "trior"])
def api(request):
    return request.param


def test_check_requires_worker(api):
    with pytest.raises(RuntimeError):
        api.from_thread.check_cancelled()

    async def main():
        with pytest.raises(RuntimeError):
            api.from_thread.check_cancelled()

    api.run(main)


def test_cancel_worker_and_reuse(api):
    def worker(scope):
        assert api.from_thread.check_cancelled() is None
        api.from_thread.run_sync(scope.cancel)
        with pytest.raises(api.Cancelled):
            api.from_thread.check_cancelled()
        api.from_thread.check_cancelled()

    async def main():
        with api.CancelScope() as scope:
            await api.to_thread.run_sync(worker, scope)
            pytest.fail("worker should have raised Cancelled")
        assert scope.cancelled_caught
        assert await api.to_thread.run_sync(api.from_thread.check_cancelled) is None

    api.run(main)


def test_worker_follows_shield_changes(api):
    def worker(outer, inner):
        api.from_thread.run_sync(outer.cancel)
        assert api.from_thread.check_cancelled() is None
        api.from_thread.run_sync(setattr, inner, "shield", False)
        with pytest.raises(api.Cancelled):
            api.from_thread.check_cancelled()
        # Re-enabling the shield does not retract a delivered cancellation.
        api.from_thread.run_sync(setattr, inner, "shield", True)
        api.from_thread.check_cancelled()
        pytest.fail("worker forgot the cancellation")

    async def main():
        with api.CancelScope() as outer:
            with api.CancelScope(shield=True) as inner:
                await api.to_thread.run_sync(worker, outer, inner)
        assert not inner.cancelled_caught
        assert outer.cancelled_caught

    api.run(main)


def test_worker_observes_deadline(api):
    def worker(scope):
        now = api.from_thread.run_sync(api.current_time)
        api.from_thread.run_sync(setattr, scope, "deadline", now + 0.03)
        stop = time.monotonic() + 3
        while time.monotonic() < stop:
            api.from_thread.check_cancelled()
            time.sleep(0.002)
        pytest.fail("deadline did not reach worker")

    async def main():
        with api.CancelScope() as scope:
            await api.to_thread.run_sync(worker, scope)
        assert scope.cancelled_caught

    api.run(main)


@pytest.mark.parametrize("after_shutdown", [False, True])
def test_check_after_abandonment(api, after_shutdown):
    release = threading.Event()
    finished = threading.Event()
    outcomes = []

    def worker(started):
        api.from_thread.run_sync(started.set)
        try:
            assert release.wait(5)
            api.from_thread.check_cancelled()
        except BaseException as exc:
            outcomes.append(type(exc))
        finally:
            finished.set()

    async def main():
        started = api.Event()

        async def caller():
            await api.to_thread.run_sync(worker, started, abandon_on_cancel=True)

        async with api.open_nursery() as nursery:
            nursery.start_soon(caller)
            await started.wait()
            nursery.cancel_scope.cancel()
        if not after_shutdown:
            release.set()
            # No loop round trip is necessary to check the worker's state.
            assert finished.wait(2)

    try:
        api.run(main)
    finally:
        release.set()
    assert finished.wait(3)
    assert outcomes == [api.Cancelled]


def test_worker_ignores_cancellation_in_sibling(api):
    def worker(cancel_sibling):
        api.from_thread.run_sync(cancel_sibling)
        assert api.from_thread.check_cancelled() is None

    async def sibling(*, task_status):
        with api.CancelScope() as scope:
            task_status.started(scope.cancel)
            await api.sleep_forever()
        assert scope.cancelled_caught

    async def main():
        async with api.open_nursery() as nursery:
            cancel = await nursery.start(sibling)
            try:
                await api.to_thread.run_sync(worker, cancel)
            finally:
                cancel()

    api.run(main)


def test_cancellation_hidden_before_callback_returns(api):
    observed = []

    def worker(outer, inner):
        def change_scopes():
            outer.cancel()
            inner.shield = True

        api.from_thread.run_sync(change_scopes)
        try:
            api.from_thread.check_cancelled()
        except api.Cancelled:
            observed.append("cancelled")
        else:
            observed.append("clear")

    async def main():
        with api.CancelScope() as outer:
            with api.CancelScope() as inner:
                await api.to_thread.run_sync(worker, outer, inner)
            await api.lowlevel.checkpoint()
        assert outer.cancelled_caught

    api.run(main)
    assert observed == ["clear"]
