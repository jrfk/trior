"""Experimental nonblocking Unix socket adapter and asynchronous address resolution."""
from concurrent.futures import ThreadPoolExecutor
import os
import socket as _socket
from socket import AF_INET, AF_INET6, AF_UNIX, SOCK_STREAM, SOCK_DGRAM, SOL_SOCKET, SO_ERROR
from . import lowlevel
from ._runtime import Cancelled


_resolver_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="trior-resolver")


async def _resolve(function, *args):
    await lowlevel.checkpoint_if_cancelled()
    # Each completion owns its own writer. A late worker can never signal a
    # subsequent query, even when the OS recycles the cancelled reader's fd.
    reader, writer = _socket.socketpair()
    with reader:
        try:
            future = _resolver_pool.submit(function, *args)
        except BaseException:
            writer.close()
            raise
        future.add_done_callback(lambda _: writer.close())
        try:
            await lowlevel.wait_readable(reader)
            return future.result()
        finally:
            future.cancel()


async def getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    """Resolve a host and service without blocking the event loop on DNS."""
    await lowlevel.checkpoint_if_cancelled()
    numeric = _socket.AI_NUMERICHOST | _socket.AI_NUMERICSERV
    try:
        if isinstance(host, str) and not host.isascii():
            import idna

            host = idna.encode(host, uts46=True)
        addresses = _socket.getaddrinfo(host, port, family, type, proto, flags | numeric)
    except _socket.gaierror as exc:
        if exc.errno != _socket.EAI_NONAME:
            await lowlevel.cancel_shielded_checkpoint()
            raise
    except Exception:
        await lowlevel.cancel_shielded_checkpoint()
        raise
    else:
        await lowlevel.cancel_shielded_checkpoint()
        return addresses
    return await _resolve(_socket.getaddrinfo, host, port, family, type, proto, flags)


async def getnameinfo(sockaddr, flags):
    """Resolve a socket address to a host and service in a worker thread."""
    return await _resolve(_socket.getnameinfo, sockaddr, flags)


class SocketType:
    def __init__(self, sock):
        self._sock = sock
        self._did_shutdown_write = False
        sock.setblocking(False)

    def fileno(self):
        return self._sock.fileno()

    def close(self):
        if self.fileno() >= 0:
            try:
                lowlevel.notify_closing(self)
            except LookupError:
                pass
            self._sock.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def bind(self, address):
        self._sock.bind(address)

    def listen(self, backlog=128):
        self._sock.listen(backlog)

    def getsockname(self):
        return self._sock.getsockname()

    def setsockopt(self, *args):
        return self._sock.setsockopt(*args)

    def shutdown(self, how):
        self._sock.shutdown(how)
        if how in (_socket.SHUT_WR, _socket.SHUT_RDWR):
            self._did_shutdown_write = True

    async def _call(self, method, writable, *args):
        await lowlevel.checkpoint_if_cancelled()
        try:
            result = method(*args)
        except BlockingIOError:
            wait = lowlevel.wait_writable if writable else lowlevel.wait_readable
            while True:
                await wait(self)
                try:
                    return method(*args)
                except BlockingIOError:
                    continue
        except BaseException:
            await lowlevel.cancel_shielded_checkpoint()
            raise
        await lowlevel.cancel_shielded_checkpoint()
        return result

    async def recv(self, size, flags=0):
        return await self._call(self._sock.recv, False, size, flags)

    async def recv_into(self, buffer, nbytes=0, flags=0):
        return await self._call(self._sock.recv_into, False, buffer, nbytes, flags)

    async def send(self, data, flags=0):
        return await self._call(self._sock.send, True, data, flags)

    async def connect(self, address):
        """Connect to a numeric IPv4 or IPv6 address with an integer port."""
        try:
            await lowlevel.checkpoint_if_cancelled()
            try:
                family = self._sock.family
                if family not in (AF_INET, AF_INET6):
                    raise NotImplementedError("connect supports IPv4 and IPv6")
                if not isinstance(address, tuple) or len(address) < 2:
                    raise TypeError("expected an address tuple")
                host, port = address[:2]
                if isinstance(host, bytes):
                    host = host.decode("ascii")
                if not isinstance(port, int):
                    raise TypeError("connect requires an integer port")
                # Validate before handing the address to CPython, which may
                # otherwise perform blocking name resolution on this thread.
                _socket.inet_pton(family, host)
                self._sock.connect((host, *address[1:]))
            except BlockingIOError:
                await lowlevel.wait_writable(self)
                error = self._sock.getsockopt(SOL_SOCKET, SO_ERROR)
                if error:
                    raise OSError(error, os.strerror(error))
            except Exception:
                await lowlevel.cancel_shielded_checkpoint()
                raise
            else:
                await lowlevel.cancel_shielded_checkpoint()
        except Cancelled:
            self.close()
            raise

    async def accept(self):
        sock, addr = await self._call(self._sock.accept, False)
        return SocketType(sock), addr


def from_stdlib_socket(sock):
    return SocketType(sock)


def socket(family=AF_INET, type=SOCK_STREAM, proto=0, fileno=None):
    return SocketType(_socket.socket(family, type, proto, fileno=fileno))


def socketpair(*args, **kwargs):
    a, b = _socket.socketpair(*args, **kwargs)
    return SocketType(a), SocketType(b)
