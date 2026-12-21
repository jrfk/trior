"""Call back into Trior from a to_thread worker."""

import contextvars
import inspect
import sys
import threading
import types
from concurrent.futures import Future

from ._native import check_cancelled as check_cancelled
from ._runtime import _runtime, _thread_state

_worker = threading.local()


class RunFinishedError(RuntimeError):
    """The run that started this worker has exited."""


class _Bridge:
    # Each job already owns a socket pair. One byte requests a callback,
    # one byte acknowledges it, and EOF in either direction signals shutdown.
    # A synchronous worker can have at most one outstanding request.
    def __init__(self, writer, cancellation):
        self.cancellation = cancellation
        self.writer = writer
        self.request = None

    def call(self, fn, args, *, is_async):
        result = Future()
        self.request = (contextvars.copy_context(), fn, args, result, is_async)
        try:
            try:
                self.writer.sendall(b"!")
                if not self.writer.recv(1):
                    raise RunFinishedError("Trior run has finished")
            except OSError as exc:
                raise RunFinishedError("Trior run has finished") from exc
        finally:
            self.request = None
        return result.result()

    async def dispatch(self, reader, wait_scope):
        context, fn, args, result, is_async = self.request
        if wait_scope is not None:
            wait_scope._runtime.worker_callback(wait_scope._id, True)
        try:
            # Preserve application context from the worker but restore loop
            # state exclusively inside this copy, even when the callback fails.
            context.run(_runtime.set, _runtime.get())
            context.run(_thread_state.set, _thread_state.get())
            sniffio = sys.modules.get("sniffio")
            if sniffio is not None:
                var = sniffio.current_async_library_cvar
                context.run(var.set, var.get(None))
            if is_async:
                await _dispatch_async(context, fn, args, result)
            else:
                value = context.run(fn, *args)
                if inspect.iscoroutine(value):
                    value.close()
                    raise TypeError("run_sync expected a synchronous function")
                result.set_result(value)
        except BaseException as exc:
            if not result.done():
                result.set_exception(exc)
            else:
                raise
        finally:
            if wait_scope is not None:
                wait_scope._runtime.worker_callback(wait_scope._id, False)
        reader.sendall(b"!")


async def _invoke(fn, args, result):
    try:
        coro = fn(*args)
        if not isinstance(coro, types.CoroutineType):
            raise TypeError("run expected an async function")
        value = await coro
    except BaseException as exc:
        result.set_exception(exc)
    else:
        result.set_result(value)


@types.coroutine
def _dispatch_async(context, fn, args, result):
    # Forward scheduler traps in the host task. Each resume, including
    # cancellation, must enter the worker's context and leave it on yield.
    coro = _invoke(fn, args, result)
    try:
        trap = context.run(coro.send, None)
        while True:
            try:
                value = yield trap
            except GeneratorExit:
                context.run(coro.close)
                raise
            except BaseException as exc:
                trap = context.run(coro.throw, exc)
            else:
                trap = context.run(coro.send, value)
    except StopIteration:
        return


def _current_bridge():
    bridge = getattr(_worker, "bridge", None)
    if bridge is None or _runtime.get(None) is not None:
        raise RuntimeError("expected a Trior worker thread")
    return bridge


def run_sync(fn, *args):
    """Run fn(*args) on the loop thread and block until it returns."""
    return _current_bridge().call(fn, args, is_async=False)


def run(afn, *args):
    """Wait in a Trior worker for afn(*args) on its originating loop."""
    return _current_bridge().call(afn, args, is_async=True)
