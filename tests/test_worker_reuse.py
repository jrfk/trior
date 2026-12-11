import contextvars
import gc
import socket
import threading
import weakref

import pytest
import trior


def test_serial_calls_reuse_worker_with_fresh_name_and_context():
    marker = contextvars.ContextVar("marker", default="unset")

    def probe():
        thread = threading.current_thread()
        before = marker.get()
        marker.set("changed by worker")
        return thread, thread.name, before

    async def main():
        marker.set("first task context")
        first, name, value = await trior.to_thread.run_sync(probe, thread_name="first job")
        assert (name, value) == ("first job", "first task context")

        marker.set("second task context")
        second, name, value = await trior.to_thread.run_sync(probe, thread_name="second job")
        assert second is first
        assert (name, value) == ("second job", "second task context")
        assert marker.get() == "second task context"

        third, name, _ = await trior.to_thread.run_sync(probe)
        assert third is first
        assert name != "second job"
        return third

    worker = trior.run(main)
    worker.join(timeout=5)
    assert not worker.is_alive()


def test_idle_worker_releases_previous_job():
    class Payload:
        pass

    def identity(payload):
        return payload

    async def main():
        payload = Payload()
        ref = weakref.ref(payload)
        assert await trior.to_thread.run_sync(identity, payload) is payload
        del payload
        # Keep the run open without submitting another job. A cached worker
        # must drop its last callable, arguments and result before waiting.
        with trior.CancelScope(deadline=trior.current_time() + 5):
            while ref() is not None:
                gc.collect()
                await trior.sleep(0.01)
        assert ref() is None

    trior.run(main)


def test_busy_abandoned_worker_isolated_from_next_call():
    reader, writer = socket.socketpair()
    finish = threading.Event()
    blocked = []

    def hold():
        blocked.append(threading.current_thread())
        writer.sendall(b"1")
        assert finish.wait(5)
        return "abandoned result"

    async def main():
        limiter = trior.CapacityLimiter(2)

        async def call(*, task_status):
            with trior.CancelScope() as scope:
                task_status.started(scope)
                await trior.to_thread.run_sync(hold, limiter=limiter, abandon_on_cancel=True)
            assert scope.cancelled_caught

        async with trior.open_nursery() as nursery:
            scope = await nursery.start(call)
            await trior.lowlevel.wait_readable(reader)
            scope.cancel()

        assert limiter.borrowed_tokens == 1
        second = await trior.to_thread.run_sync(threading.current_thread, limiter=limiter)
        assert second is not blocked[0]
        assert limiter.borrowed_tokens == 1
        return second

    with reader, writer:
        try:
            other = trior.run(main)
            assert blocked[0].is_alive()
        finally:
            finish.set()
    for worker in (*blocked, other):
        worker.join(timeout=5)
        assert not worker.is_alive()


def test_worker_burst_retires_excess_idle_threads():
    # An idle cache bound must still allow twelve simultaneous active calls.
    count = 12
    ready = threading.Barrier(count, timeout=5)
    workers = []

    def work():
        ready.wait()
        return threading.current_thread()

    async def call():
        workers.append(await trior.to_thread.run_sync(work))

    async def main():
        async with trior.open_nursery() as nursery:
            for _ in range(count):
                nursery.start_soon(call)
        assert len(set(workers)) == count
        with trior.CancelScope(deadline=trior.current_time() + 5):
            while sum(thread.is_alive() for thread in workers) > 8:
                await trior.sleep(0.01)
        assert 0 < sum(thread.is_alive() for thread in workers) <= 8

    trior.run(main)
    for worker in workers:
        worker.join(timeout=5)
        assert not worker.is_alive()


def test_failed_job_name_releases_capacity():
    class BadName(str):
        def __str__(self):
            raise ValueError("cannot name job")

    async def main():
        limiter = trior.CapacityLimiter(1)
        with pytest.raises(ValueError, match="cannot name job"):
            await trior.to_thread.run_sync(int, thread_name=BadName("name"), limiter=limiter)
        assert limiter.borrowed_tokens == 0
        assert await trior.to_thread.run_sync(int, "42", limiter=limiter) == 42

    trior.run(main)
