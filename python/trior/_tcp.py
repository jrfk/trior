"""High-level TCP helpers for stream sockets."""
import errno
import socket
from contextlib import ExitStack, suppress

from . import lowlevel
from . import socket as tsocket
from ._runtime import CancelScope, Event, current_time, open_nursery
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


async def _connect_target(target, local_address):
    family, kind, proto, _, address = target
    sock = tsocket.socket(family, kind, proto)
    try:
        if local_address is not None:
            source = socket.getaddrinfo(
                local_address, 0, family, kind, proto,
                socket.AI_NUMERICHOST | socket.AI_NUMERICSERV,
            )[0][4]
            with suppress(AttributeError, OSError):
                sock.setsockopt(socket.IPPROTO_IP, socket.IP_BIND_ADDRESS_NO_PORT, 1)
            sock.bind(source)
        await sock.connect(address)
        await lowlevel.checkpoint_if_cancelled()
        return SocketStream(sock)
    except BaseException:
        sock.close()
        raise


async def _race_targets(targets, local_address, delay, errors):
    # Move the first alternative address family into second place (RFC 6555).
    for index, target in enumerate(targets[1:], 1):
        if target[0] != targets[0][0]:
            targets.insert(1, targets.pop(index))
            break

    winner = None

    async def attempt(target, failed):
        nonlocal winner
        try:
            stream = await _connect_target(target, local_address)
        except OSError as exc:
            errors.append(exc)
            failed.set()
        else:
            if winner is None:
                winner = stream
                nursery.cancel_scope.cancel()
            else:
                stream.socket.close()

    try:
        async with open_nursery() as nursery:
            for index, target in enumerate(targets):
                failed = Event()
                nursery.start_soon(attempt, target, failed)
                if index + 1 < len(targets):
                    with CancelScope(deadline=current_time() + delay):
                        await failed.wait()
        await lowlevel.checkpoint_if_cancelled()
        return winner
    except BaseException:
        if winner is not None:
            winner.socket.close()
        raise


async def open_tcp_stream(host, port, *, happy_eyeballs_delay=0.25, local_address=None):
    """Connect to a hostname or IP, staggering attempts across resolved addresses."""
    if not isinstance(host, (str, bytes)):
        raise ValueError("host must be str or bytes")
    if not isinstance(port, int):
        raise TypeError("port must be an int")

    targets = await tsocket.getaddrinfo(
        host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP,
    )
    if not targets:
        raise OSError(f"no results found for {host!r}")

    errors = []
    if len(targets) == 1:
        try:
            return await _connect_target(targets[0], local_address)
        except OSError as exc:
            errors.append(exc)
    else:
        delay = 0.25 if happy_eyeballs_delay is None else happy_eyeballs_delay
        stream = await _race_targets(list(targets), local_address, delay, errors)
        if stream is not None:
            return stream

    name = host.decode("ascii", "backslashreplace") if isinstance(host, bytes) else host
    endpoint = f"[{name}]:{port}" if ":" in name else f"{name}:{port}"
    message = f"all attempts to connect to {endpoint} failed"
    raise OSError(message) from ExceptionGroup(message, errors)
