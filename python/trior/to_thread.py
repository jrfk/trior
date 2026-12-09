"""Run synchronous callables in worker threads."""
import contextvars
import inspect
import socket
import sys
import threading
from concurrent.futures import Future

from . import lowlevel
from ._capacity import CapacityLimiter
from ._runtime import Cancelled, CancelScope, _runtime, _thread_state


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


def _work(writer, future, context, function, args):
    with writer:
        try:
            value = context.run(function, *args)
            if inspect.iscoroutine(value):
                value.close()
                raise TypeError("run_sync expected a synchronous function")
        except BaseException as exc:
            future.set_exception(exc)
        else:
            future.set_result(value)
    # Closing this job's writer wakes its reader, even if the worker finished
    # before the reactor registered the descriptor.


async def _finish_abandoned(reader, limiter, borrower):
    with reader:
        await lowlevel.wait_readable(reader)
        try:
            limiter.release_on_behalf_of(borrower)
        except BaseException:
            # An abandoned call no longer has a task to receive this outcome.
            pass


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
    try:
        reader, writer = socket.socketpair()
        try:
            thread = threading.Thread(
                target=_work, args=(writer, future, context, sync_fn, args),
                name=thread_name, daemon=True,
            )
            thread.start()
        except BaseException:
            reader.close()
            writer.close()
            raise
    except BaseException:
        limiter.release_on_behalf_of(borrower)
        raise

    try:
        with CancelScope(shield=not abandon):
            await lowlevel.wait_readable(reader)
    except Cancelled:
        # Transfer ownership of the reader and token to the run. Shutdown
        # cancels this watcher without joining an abandoned worker.
        state.watchers.start_soon(_finish_abandoned, reader, limiter, borrower)
        raise
    else:
        reader.close()
        try:
            return future.result()
        finally:
            limiter.release_on_behalf_of(borrower)
