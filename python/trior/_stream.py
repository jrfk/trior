"""Byte streams backed by connected Trior sockets."""
import errno
import socket as stdlib
from contextlib import contextmanager, suppress

from . import lowlevel
from ._runtime import BrokenResourceError, ClosedResourceError
from .socket import SocketType


@contextmanager
def _stream_errors():
    try:
        yield
    except OSError as exc:
        if exc.errno == errno.EBADF:
            raise ClosedResourceError("socket is closed") from exc
        raise BrokenResourceError("socket operation failed") from exc


class SocketStream:
    def __init__(self, socket):
        if not isinstance(socket, SocketType):
            raise TypeError("expected a Trior socket")
        if socket._sock.type != stdlib.SOCK_STREAM:
            raise ValueError("expected a stream socket")
        self.socket = socket
        self._sending = False
        with suppress(OSError):
            socket.setsockopt(stdlib.IPPROTO_TCP, stdlib.TCP_NODELAY, 1)

    @contextmanager
    def _send_operation(self):
        if self._sending:
            raise lowlevel.BusyResourceError("another task is sending on this stream")
        self._sending = True
        try:
            with _stream_errors():
                yield
        finally:
            self._sending = False

    async def send_all(self, data):
        with self._send_operation(), memoryview(data).cast("B") as view:
            if self.socket._did_shutdown_write or self.socket.fileno() < 0:
                raise ClosedResourceError("send side is closed")
            if not view:
                await lowlevel.checkpoint()
            sent = 0
            while sent < len(view):
                n = await self.socket.send(view[sent:])
                if n == 0:
                    raise BrokenResourceError("send made no progress")
                sent += n

    async def receive_some(self, max_bytes=None):
        if max_bytes is None:
            max_bytes = 65536
        if max_bytes < 1:
            raise ValueError("max_bytes must be positive")
        with _stream_errors():
            return await self.socket.recv(max_bytes)

    async def wait_send_all_might_not_block(self):
        with self._send_operation():
            if self.socket.fileno() < 0:
                raise ClosedResourceError("socket is closed")
            await lowlevel.wait_writable(self.socket)

    async def send_eof(self):
        with self._send_operation():
            await lowlevel.checkpoint()
            if not self.socket._did_shutdown_write:
                self.socket.shutdown(stdlib.SHUT_WR)

    async def aclose(self):
        self.socket.close()
        await lowlevel.checkpoint()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.aclose()


# A failed incoming connection can surface as an error on the listening socket.
_RETRY_ACCEPT = {
    getattr(errno, name)
    for name in (
        "EPERM", "ECONNABORTED", "EPROTO", "ENETDOWN", "ENOPROTOOPT",
        "EHOSTDOWN", "ENONET", "EHOSTUNREACH", "EOPNOTSUPP", "ENETUNREACH",
        "ENOSR", "ESOCKTNOSUPPORT", "EPROTONOSUPPORT", "ETIMEDOUT", "ECONNRESET",
    )
    if hasattr(errno, name)
}


class SocketListener:
    """Own a listening stream socket and accept connections as SocketStreams."""

    def __init__(self, socket):
        if not isinstance(socket, SocketType):
            raise TypeError("expected a Trior socket")
        if socket._sock.type != stdlib.SOCK_STREAM:
            raise ValueError("expected a stream socket")
        # Some platforms cannot report SO_ACCEPTCONN.
        with suppress(OSError):
            if not socket._sock.getsockopt(stdlib.SOL_SOCKET, stdlib.SO_ACCEPTCONN):
                raise ValueError("socket must be listening")
        self.socket = socket

    async def accept(self):
        while True:
            try:
                client, _ = await self.socket.accept()
            except OSError as exc:
                if exc.errno in (errno.EBADF, errno.ENOTSOCK):
                    raise ClosedResourceError("listener is closed") from exc
                if exc.errno not in _RETRY_ACCEPT:
                    raise
            else:
                try:
                    return SocketStream(client)
                except BaseException:
                    client.close()
                    raise

    async def aclose(self):
        self.socket.close()
        await lowlevel.checkpoint()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.aclose()
