import errno
import socket

import pytest
import trio
import trior


@pytest.mark.parametrize("api", [trio, trior])
@pytest.mark.parametrize("host", ["127.0.0.1", b"127.0.0.1", "::1"])
def test_numeric_stream(api, host):
    ip = host.decode() if isinstance(host, bytes) else host
    if ip == "::1":
        try:
            with socket.socket(socket.AF_INET6) as probe:
                probe.bind((ip, 0))
        except OSError:
            pytest.skip("IPv6 loopback unavailable")

    async def main():
        listener, = await api.open_tcp_listeners(0, host=ip)
        async with listener:
            port = listener.socket.getsockname()[1]
            async with await api.open_tcp_stream(
                host, port, local_address=ip, happy_eyeballs_delay=None,
            ) as client, await listener.accept() as server:
                assert isinstance(client, api.SocketStream)
                assert client.socket.getsockname()[0] == ip
                await client.send_all(b"x")
                assert await server.receive_some(1) == b"x"
                await server.send_all(b"y")
                assert await client.receive_some(1) == b"y"
            assert client.socket.fileno() == -1

    api.run(main)


@pytest.mark.parametrize("api", [trio, trior])
def test_arguments_and_cancelled_entry(api):
    async def main():
        with pytest.raises(ValueError):
            await api.open_tcp_stream(None, 80)
        with pytest.raises(TypeError):
            await api.open_tcp_stream("127.0.0.1", "80")
        with api.CancelScope() as scope:
            scope.cancel()
            await api.open_tcp_stream("127.0.0.1", 1)
        assert scope.cancelled_caught

    api.run(main)


@pytest.mark.parametrize("api", [trio, trior])
def test_incompatible_source_preserves_cause(api):
    async def main():
        with pytest.raises(OSError) as raised:
            await api.open_tcp_stream("127.0.0.1", 1, local_address="::1")
        cause = raised.value.__cause__
        assert isinstance(cause, ExceptionGroup)
        assert isinstance(cause.exceptions[0], OSError)

    api.run(main)


def test_error_cancel_and_ownership(monkeypatch):
    async def main():
        opened = []
        async def refuse(sock, target):
            opened.append(sock)
            raise ConnectionRefusedError(errno.ECONNREFUSED, "refused")

        monkeypatch.setattr(trior.socket.SocketType, "connect", refuse)
        with pytest.raises(OSError) as raised:
            await trior.open_tcp_stream("127.0.0.1", 1)
        assert raised.value.__cause__.exceptions[0].errno == errno.ECONNREFUSED
        assert opened.pop().fileno() == -1

        entered = trior.Event()
        async def pending(sock, target):
            opened.append(sock)
            entered.set()
            await trior.sleep_forever()

        monkeypatch.setattr(trior.socket.SocketType, "connect", pending)
        async with trior.open_nursery() as nursery:
            nursery.start_soon(trior.open_tcp_stream, "127.0.0.1", 1)
            await entered.wait()
            nursery.cancel_scope.cancel()
        assert opened.pop().fileno() == -1

    trior.run(main)


@pytest.mark.parametrize("api", [trio, trior])
@pytest.mark.parametrize("host", ["localhost", b"localhost"])
def test_hostname_stream(api, host):
    async def main():
        listener, = await api.open_tcp_listeners(0, host="127.0.0.1")
        async with listener:
            port = listener.socket.getsockname()[1]
            async with await api.open_tcp_stream(host, port) as client:
                async with await listener.accept() as server:
                    await client.send_all(b"x")
                    assert await server.receive_some(1) == b"x"

    api.run(main)


def test_all_candidates_fail_in_order(monkeypatch):
    ports = (123, 456)
    sockets = []

    async def resolve(*args, **kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", port))
                for port in ports]

    async def refuse(sock, target):
        assert all(previous.fileno() == -1 for previous in sockets)
        sockets.append(sock)
        raise OSError(f"refused {target[1]}")

    monkeypatch.setattr(trior.socket, "getaddrinfo", resolve)
    monkeypatch.setattr(trior.socket.SocketType, "connect", refuse)
    async def connect_all():
        with trior.CancelScope(deadline=trior.current_time() + 2):
            await trior.open_tcp_stream("example.invalid", 80, happy_eyeballs_delay=60)

    with pytest.raises(OSError) as exc:
        trior.run(connect_all)
    assert [str(err) for err in exc.value.__cause__.exceptions] == [
        f"refused {port}" for port in ports
    ]
    assert all(sock.fileno() == -1 for sock in sockets)


def test_stalled_first_address_and_family_order(monkeypatch):
    families = [socket.AF_INET, socket.AF_INET, socket.AF_INET6]
    seen = []

    async def resolve(*args, **kwargs):
        return [(family, socket.SOCK_STREAM, 0, "", ("unused", i))
                for i, family in enumerate(families)]

    async def connect(sock, target):
        seen.append((target[1], sock, trior.current_time()))
        if target[1] == 0:
            await trior.sleep_forever()

    # Real descriptors keep ownership assertions meaningful without requiring IPv6.
    create = trior.socket.socket
    monkeypatch.setattr(trior.socket, "socket", lambda *args: create(socket.AF_INET))
    monkeypatch.setattr(trior.socket, "getaddrinfo", resolve)
    monkeypatch.setattr(trior.socket.SocketType, "connect", connect)

    async def main():
        start = trior.current_time()
        with trior.CancelScope(deadline=start + 2) as timeout:
            async with await trior.open_tcp_stream("test", 80, happy_eyeballs_delay=0.02):
                assert [entry[0] for entry in seen] == [0, 2]
                assert seen[1][2] - start >= 0.02
                assert seen[0][1].fileno() == -1
                assert seen[1][1].fileno() >= 0
        assert not timeout.cancelled_caught
        assert all(sock.fileno() == -1 for _, sock, _ in seen)

    trior.run(main)


def test_cancel_overlapping_attempts(monkeypatch):
    opened = []
    both_started = trior.Event()

    async def resolve(*args, **kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", port))
                for port in (1, 2)]

    async def pending(sock, target):
        opened.append(sock)
        if len(opened) == 2:
            both_started.set()
        await trior.sleep_forever()

    monkeypatch.setattr(trior.socket, "getaddrinfo", resolve)
    monkeypatch.setattr(trior.socket.SocketType, "connect", pending)

    async def client():
        await trior.open_tcp_stream("test", 80, happy_eyeballs_delay=0)

    async def main():
        with trior.CancelScope(deadline=trior.current_time() + 2) as timeout:
            async with trior.open_nursery() as nursery:
                nursery.start_soon(client)
                await both_started.wait()
                nursery.cancel_scope.cancel()
        assert not timeout.cancelled_caught
        assert len(opened) == 2
        assert all(sock.fileno() == -1 for sock in opened)

    trior.run(main)
