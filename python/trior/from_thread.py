"""Call back into Trior from a to_thread worker."""

import contextvars
import inspect
import sys
import threading
from concurrent.futures import Future

from ._runtime import _runtime, _thread_state

_worker = threading.local()


class RunFinishedError(RuntimeError):
    """The run that started this worker has exited."""


class _Bridge:
    # Each job already owns a socket pair. One byte requests a callback,
    # one byte acknowledges it, and EOF in either direction signals shutdown.
    # A synchronous worker can have at most one outstanding request.
    def __init__(self, writer):
        self.writer = writer
        self.request = None

    def call(self, fn, args):
        result = Future()
        self.request = (contextvars.copy_context(), fn, args, result)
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

    def dispatch(self, reader):
        context, fn, args, result = self.request
        try:
            # Preserve application context from the worker but restore loop
            # state exclusively inside this copy, even when the callback fails.
            context.run(_runtime.set, _runtime.get())
            context.run(_thread_state.set, _thread_state.get())
            sniffio = sys.modules.get("sniffio")
            if sniffio is not None:
                var = sniffio.current_async_library_cvar
                context.run(var.set, var.get(None))
            value = context.run(fn, *args)
            if inspect.iscoroutine(value):
                value.close()
                raise TypeError("run_sync expected a synchronous function")
        except BaseException as exc:
            result.set_exception(exc)
        else:
            result.set_result(value)
        reader.sendall(b"!")


def run_sync(sync_fn, *args):
    """Run sync_fn(*args) on the loop thread and block until it returns."""
    bridge = getattr(_worker, "bridge", None)
    if bridge is None or _runtime.get(None) is not None:
        raise RuntimeError("expected a Trior worker thread")
    return bridge.call(sync_fn, args)
