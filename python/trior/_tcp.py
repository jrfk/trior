"""High-level TCP helpers for numeric addresses."""
import errno
import socket
from contextlib import ExitStack

from . import lowlevel
from . import socket as tsocket
from ._stream import SocketListener


async def open_tcp_listeners(port, *, host=None, backlog=None):
    """Listen on a numeric IP or, with host=None, available wildcard addresses."""
    if not isinstance(port, int):
        raise TypeError("port must be an int")
    if backlog is not None and not isinstance(backlog, int):
        raise TypeError("backlog must be an int or None")
    backlog = 65535 if backlog is None else min(backlog, 65535)

    await lowlevel.checkpoint()
    addresses = socket.getaddrinfo(
        host, port, type=socket.SOCK_STREAM,
        flags=socket.AI_PASSIVE | socket.AI_NUMERICHOST | socket.AI_NUMERICSERV,
    )
    listeners = []
    unsupported = []
    with ExitStack() as cleanup:
        for family, kind, protocol, _, address in addresses:
            try:
                sock = tsocket.socket(family, kind, protocol)
            except OSError as exc:
                if exc.errno != errno.EAFNOSUPPORT:
                    raise
                unsupported.append(exc)
                continue
            cleanup.callback(sock.close)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if family == socket.AF_INET6:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            sock.bind(address)
            sock.listen(backlog)
            listeners.append(SocketListener(sock))
        if not listeners and unsupported:
            raise OSError(errno.EAFNOSUPPORT, "no supported address family") from ExceptionGroup(
                "unsupported address families", unsupported
            )
        cleanup.pop_all()
    return listeners
