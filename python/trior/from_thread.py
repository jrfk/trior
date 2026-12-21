"""Call back into Trior from another thread."""

import contextvars
import inspect
import socket
import sys
import threading
import types
from concurrent.futures import Future

from ._native import check_cancelled as check_cancelled
from ._runtime import _loop_thread, _runtime, _thread_state

_worker = threading.local()


class RunFinishedError(RuntimeError):
    """The target run has exited."""


def _restore_loop_context(context):
    # Preserve application context from the caller but restore loop
    # state exclusively inside this copy, even when the callback fails.
    context.run(_runtime.set, _runtime.get())
    context.run(_thread_state.set, _thread_state.get())
    sniffio = sys.modules.get("sniffio")
    if sniffio is not None:
        var = sniffio.current_async_library_cvar
        context.run(var.set, var.get(None))


def _invoke_sync(context, fn, args, result):
    value = context.run(fn, *args)
    if inspect.iscoroutine(value):
        value.close()
        raise TypeError("run_sync expected a synchronous function")
    result.set_result(value)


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
            _restore_loop_context(context)
            if is_async:
                await _dispatch_async(context, fn, args, result)
            else:
                _invoke_sync(context, fn, args, result)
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


class TrioToken:
    """Handle to one run for explicit from_thread calls."""

    def __init__(self, watchers):
        self._owner = threading.get_ident()
        self._lock = threading.Lock()
        self._pending = []
        self._reader, self._writer = socket.socketpair()
        try:
            self._reader.setblocking(False)
            self._writer.setblocking(False)
            # The first caller's application context may be short lived.
            context = contextvars.Context()
            _restore_loop_context(context)
            context.run(watchers.start_soon, self._serve, watchers)
        except BaseException:
            self._close()
            raise

    def _call(self, fn, args, is_async):
        result = Future()
        request = contextvars.copy_context(), fn, args, result, is_async
        with self._lock:
            if self._pending is None:
                raise RunFinishedError("Trior run has finished")
            if self._owner == threading.get_ident():
                raise RuntimeError("cannot block the loop thread")
            # One byte per batch. The reader takes the entire batch under
            # this lock before producers can signal the next one.
            if not self._pending:
                self._writer.sendall(b"!")
            self._pending.append(request)
        return result.result()

    async def _serve(self, watchers):
        from .lowlevel import wait_readable

        try:
            while True:
                await wait_readable(self._reader)
                with self._lock:
                    self._reader.recv(1)
                    batch, self._pending = self._pending, []
                for context, fn, args, result, is_async in batch:
                    try:
                        _restore_loop_context(context)
                        if is_async:
                            context.run(watchers.start_soon, _invoke, fn, args, result)
                        else:
                            _invoke_sync(context, fn, args, result)
                    except BaseException as exc:
                        result.set_exception(exc)
                del batch, context, fn, args, result
        finally:
            self._close()

    def _close(self):
        with self._lock:
            pending, self._pending = self._pending, None
        if pending is not None:
            self._reader.close()
            self._writer.close()
            for request in pending:
                request[3].set_exception(RunFinishedError("Trior run has finished"))


def current_trio_token():
    """Return the same token throughout this run."""
    state = _thread_state.get(None)
    if state is None or not getattr(_loop_thread, "running", False):
        raise RuntimeError("expected an active Trior run")
    if state.trio_token is None:
        state.trio_token = TrioToken(state.watchers)
    return state.trio_token


def _call(token, fn, args, is_async):
    if token is None:
        return _current_bridge().call(fn, args, is_async=is_async)
    if not isinstance(token, TrioToken):
        raise RuntimeError("expected a TrioToken")
    if getattr(_loop_thread, "running", False):
        raise RuntimeError("cannot block a running event loop")
    return token._call(fn, args, is_async)


def run_sync(fn, *args, trio_token=None):
    """Run fn(*args) on the loop thread and block until it returns."""
    return _call(trio_token, fn, args, False)


def run(afn, *args, trio_token=None):
    """Wait for afn(*args) on the originating or explicit loop."""
    return _call(trio_token, afn, args, True)
