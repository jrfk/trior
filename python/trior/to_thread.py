"""Run synchronous callables in worker threads."""
import contextvars
import inspect
import queue
import socket
import sys
import threading
from concurrent.futures import Future

from . import lowlevel
from .from_thread import _Bridge, _worker
from ._capacity import CapacityLimiter
from ._runtime import Event, CancelScope, _runtime, _thread_state


def _state():
    state = _thread_state.get(None)
    if state is None:
        raise RuntimeError("a running Trior task is required")
    return state


def current_default_thread_limiter():
    """Return the worker capacity limiter shared by tasks in this run."""
    state = _state()
    if state.default_limiter is None:
        state.default_limiter = CapacityLimiter(40)
    return state.default_limiter


def _work(thread, default_name, name, bridge, future, context, function, args):
    with bridge.writer:
        try:
            thread.name = default_name if name is None else name
            _worker.bridge = bridge
            try:
                bridge.cancellation.attach()
                value = context.run(function, *args)
            finally:
                bridge.cancellation.clear()
                del _worker.bridge
            if inspect.iscoroutine(value):
                value.close()
                raise TypeError("run_sync expected a synchronous function")
        except BaseException as exc:
            future.set_exception(exc)
        else:
            future.set_result(value)
    # Closing this job's writer wakes its reader, even if the worker finished
    # before the reactor registered the descriptor.


def _serve(jobs):
    thread = threading.current_thread()
    default_name = thread.name
    while (job := jobs.get()) is not None:
        try:
            _work(thread, default_name, *job)
        finally:
            thread.name = default_name
            del job


class _WorkerPool:
    # All bookkeeping belongs to the event-loop thread. Each worker only
    # consumes its own mailbox and signals completion through the job socket.
    def __init__(self):
        self.workers = set()
        self.idle = []

    def submit(self, job):
        if self.idle:
            jobs = self.idle.pop()
        else:
            jobs = queue.SimpleQueue()
            thread = threading.Thread(target=_serve, args=(jobs,), daemon=True)
            thread.start()
            self.workers.add(jobs)
        jobs.put(job)
        return jobs

    def recycle(self, jobs):
        if len(self.idle) < 8:
            self.idle.append(jobs)
        else:
            self.workers.remove(jobs)
            jobs.put(None)

    def close(self):
        # Busy abandoned workers consume the sentinel after their call returns.
        for jobs in self.workers:
            jobs.put(None)
        self.workers.clear()
        self.idle.clear()


async def _wait_for_worker(reader, bridge, wait_scope=None):
    while True:
        await lowlevel.wait_readable(reader)
        if bridge.request is None:
            # Normal completion needs no extra syscall. Only the worker can
            # signal readiness, and a request stays live until acknowledged.
            return
        if not reader.recv(1):
            return
        await bridge.dispatch(reader, wait_scope)


async def _watch_worker(reader, bridge, limiter, borrower, pool, jobs, done, released):
    # Own the socket from submission through completion. The host can leave
    # at any checkpoint without transferring an in-flight callback.
    with reader:
        await _wait_for_worker(reader, bridge)
    pool.recycle(jobs)
    try:
        limiter.release_on_behalf_of(borrower)
    except BaseException as exc:
        released.set_exception(exc)
    else:
        released.set_result(None)
    done.set()


async def run_sync(sync_fn, *args, thread_name=None, abandon_on_cancel=False, limiter=None):
    """Run sync_fn(*args) in a daemon worker and await its result."""
    await lowlevel.checkpoint_if_cancelled()
    abandon = bool(abandon_on_cancel)
    state = _state()
    if limiter is None:
        limiter = current_default_thread_limiter()
    context = contextvars.copy_context()
    # Workers inherit application variables but cannot access the running loop.
    context.run(_runtime.set, None)
    context.run(_thread_state.set, None)
    sniffio = sys.modules.get("sniffio")
    if sniffio is not None:
        context.run(sniffio.current_async_library_cvar.set, None)
    borrower = object()
    future = Future()
    await limiter.acquire_on_behalf_of(borrower)
    with CancelScope(shield=not abandon) as wait_scope:
        try:
            reader, writer = socket.socketpair()
            try:
                if state.pool is None:
                    state.pool = _WorkerPool()
                name = str(thread_name) if thread_name else None
                reader.setblocking(False)
                writer.setblocking(True)
                bridge = _Bridge(writer, _runtime.get().worker_cancellation())
                jobs = state.pool.submit((name, bridge, future, context, sync_fn, args))
            except BaseException:
                reader.close()
                writer.close()
                raise
        except BaseException:
            limiter.release_on_behalf_of(borrower)
            raise


        if abandon:
            done, released = Event(), Future()
            state.watchers.start_soon(
                _watch_worker, reader, bridge, limiter, borrower, state.pool, jobs, done, released
            )
            await done.wait()
            released.result()
            return future.result()

        await _wait_for_worker(reader, bridge, wait_scope)

    reader.close()
    state.pool.recycle(jobs)
    try:
        return future.result()
    finally:
        limiter.release_on_behalf_of(borrower)
