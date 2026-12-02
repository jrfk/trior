"""High-level TCP helpers for numeric addresses."""
import errno
import socket
from contextlib import ExitStack, suppress

from . import lowlevel
from . import socket as tsocket
from ._stream import SocketListener, SocketStream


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


async def open_tcp_stream(host, port, *, happy_eyeballs_delay=0.25, local_address=None):
    """Connect to a numeric TCP endpoint, optionally binding a numeric source IP.

    A numeric address has a single target, so no fallback delay is needed.
    """
    if not isinstance(host, (str, bytes)):
        raise ValueError("host must be str or bytes")
    if not isinstance(port, int):
        raise TypeError("port must be an int")

    await lowlevel.checkpoint()
    flags = socket.AI_NUMERICHOST | socket.AI_NUMERICSERV
    family, kind, proto, _, target = socket.getaddrinfo(
        host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP, flags=flags,
    )[0]
    with ExitStack() as cleanup:
        try:
            sock = tsocket.socket(family, kind, proto)
            cleanup.callback(sock.close)
            if local_address is not None:
                source = socket.getaddrinfo(
                    local_address, 0, family, kind, proto, flags,
                )[0][4]
                with suppress(AttributeError, OSError):
                    sock.setsockopt(socket.IPPROTO_IP, socket.IP_BIND_ADDRESS_NO_PORT, 1)
                sock.bind(source)
            await sock.connect(target)
        except OSError as exc:
            ip = host.decode("ascii") if isinstance(host, bytes) else host
            endpoint = f"[{ip}]:{port}" if ":" in ip else f"{ip}:{port}"
            message = f"all attempts to connect to {endpoint} failed"
            raise OSError(message) from ExceptionGroup(message, [exc])
        await lowlevel.checkpoint_if_cancelled()
        stream = SocketStream(sock)
        cleanup.pop_all()
        return stream
