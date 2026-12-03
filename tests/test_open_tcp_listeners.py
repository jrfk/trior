import errno
import socket

import pytest
import trio
import trior


@pytest.mark.parametrize("api", [trio, trior])
@pytest.mark.parametrize("host", ["127.0.0.1", b"127.0.0.1", "::1", None, "localhost", b"localhost"])
def test_open_and_accept(api, host):
    if host == "::1":
        try:
            with socket.socket(socket.AF_INET6) as probe:
                probe.bind(("::1", 0))
        except OSError:
            pytest.skip("IPv6 loopback unavailable")

    async def main():
        listeners = await api.open_tcp_listeners(0, host=host, backlog=4)
        try:
            assert listeners
            for listener in listeners:
                assert isinstance(listener, api.SocketListener)
                address = listener.socket.getsockname()
                ipv6 = len(address) == 4
                assert address[1] > 0
                if host is None:
                    assert address[0] == ("::" if ipv6 else "0.0.0.0")
                with api.socket.socket(socket.AF_INET6 if ipv6 else socket.AF_INET) as client:
                    target = (("::1" if ipv6 else "127.0.0.1"), address[1]) if host is None else address
                    await client.connect(target)
                    async with await listener.accept() as peer:
                        await peer.send_all(b"x")
                        assert await client.recv(1) == b"x"
        finally:
            for listener in listeners:
                await listener.aclose()

    api.run(main)


@pytest.mark.parametrize("api", [trio, trior])
def test_invalid_arguments_and_cancellation(api):
    async def main():
        with pytest.raises(TypeError):
            await api.open_tcp_listeners("80")
        with pytest.raises(TypeError):
            await api.open_tcp_listeners(0, backlog="4")
        with api.CancelScope() as scope:
            scope.cancel()
            await api.open_tcp_listeners(0, host="127.0.0.1")
        assert scope.cancelled_caught

    api.run(main)


def test_partial_failure(monkeypatch):
    async def main():
        async def resolve(host, port, *, type, flags):
            assert flags == socket.AI_PASSIVE
            return [(socket.AF_INET, type, 0, "", ("127.0.0.1", 0))] * 2

        opened = []
        make_socket = trior.socket.socket

        def make(*args):
            if opened:
                raise OSError(errno.EMFILE, "socket limit")
            sock = make_socket(*args)
            opened.append(sock)
            return sock

        monkeypatch.setattr(trior.socket, "getaddrinfo", resolve)
        monkeypatch.setattr(trior.socket, "socket", make)
        with pytest.raises(OSError) as exc:
            await trior.open_tcp_listeners(0)
        assert exc.value.errno == errno.EMFILE
        assert opened[0].fileno() == -1

    trior.run(main)


def test_cancel_during_listener_resolution(monkeypatch):
    resolving = trior.Event()

    async def resolve(*args, **kwargs):
        resolving.set()
        await trior.sleep_forever()

    def unexpected(*args):
        pytest.fail("socket opened before resolution finished")

    monkeypatch.setattr(trior.socket, "getaddrinfo", resolve)
    monkeypatch.setattr(trior.socket, "socket", unexpected)

    async def listen():
        await trior.open_tcp_listeners(0, host="example.invalid")

    async def main():
        async with trior.open_nursery() as nursery:
            nursery.start_soon(listen)
            await resolving.wait()
            nursery.cancel_scope.cancel()

    trior.run(main)
