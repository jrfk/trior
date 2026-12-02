import errno
import socket

import pytest
import trio
import trior


@pytest.mark.parametrize("api", [trio, trior])
@pytest.mark.parametrize("host", ["127.0.0.1", b"127.0.0.1", "::1", None])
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
                    await client.connect(("::1" if ipv6 else "127.0.0.1", address[1]))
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


def test_numeric_resolution_and_partial_failure(monkeypatch):
    from trior import _tcp

    async def main():
        with pytest.raises(socket.gaierror):
            await trior.open_tcp_listeners(0, host="localhost")

        def resolve(host, port, *, type, flags):
            assert flags & socket.AI_NUMERICHOST
            return [(socket.AF_INET, type, 0, "", ("127.0.0.1", 0))] * 2

        opened = []
        make_socket = trior.socket.socket

        def make(*args):
            if opened:
                raise OSError(errno.EMFILE, "socket limit")
            sock = make_socket(*args)
            opened.append(sock)
            return sock

        monkeypatch.setattr(_tcp.socket, "getaddrinfo", resolve)
        monkeypatch.setattr(trior.socket, "socket", make)
        with pytest.raises(OSError) as exc:
            await trior.open_tcp_listeners(0)
        assert exc.value.errno == errno.EMFILE
        assert opened[0].fileno() == -1

    trior.run(main)
