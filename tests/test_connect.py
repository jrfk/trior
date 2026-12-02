import errno
import socket
import sys

import pytest
import trio
import trior


@pytest.mark.parametrize("api", [trio, trior])
@pytest.mark.parametrize("family,host", [(socket.AF_INET, "127.0.0.1"), (socket.AF_INET6, "::1")])
def test_loopback(api, family, host):
    async def main():
        with socket.socket(family) as listener:
            try:
                listener.bind((host, 0))
            except OSError:
                if family == socket.AF_INET6:
                    pytest.skip("IPv6 loopback unavailable")
                raise
            listener.listen()
            with api.socket.from_stdlib_socket(listener) as server, api.socket.socket(family) as client:
                await client.connect(listener.getsockname())
                peer, _ = await server.accept()
                with peer:
                    assert await peer.send(b"x") == 1
                    assert await client.recv(1) == b"x"

    api.run(main)


@pytest.mark.skipif(sys.platform == "darwin", reason="macOS runners may silently drop refused connections")
@pytest.mark.parametrize("api", [trio, trior])
def test_refused(api):
    async def main():
        with socket.socket() as reserved, api.socket.socket() as client:
            reserved.bind(("127.0.0.1", 0))
            with pytest.raises(ConnectionRefusedError):
                await client.connect(reserved.getsockname())

    api.run(main)


@pytest.mark.parametrize("api", [trio, trior])
def test_cancelled_connect_closes(api):
    async def main():
        with api.socket.socket() as client:
            with api.CancelScope() as scope:
                scope.cancel()
                await client.connect(("127.0.0.1", 1))
            assert scope.cancelled_caught
            assert client.fileno() == -1

    api.run(main)


def test_hostname_rejected_before_resolution():
    class NoConnect(socket.socket):
        def connect(self, address):
            pytest.fail("hostname reached the underlying socket")

    async def main():
        with trior.socket.from_stdlib_socket(NoConnect()) as client:
            with pytest.raises(OSError):
                await client.connect(("example.invalid", 80))

    trior.run(main)


def test_cancel_during_connect_wait(monkeypatch):
    class PendingConnect(socket.socket):
        def connect(self, address):
            raise BlockingIOError("connection in progress")

    async def main():
        entered_wait = trior.Event()
        scope = trior.CancelScope()

        async def wait_writable(sock):
            assert sock is client
            entered_wait.set()
            await trior.sleep_forever()

        async def connect():
            with scope:
                await client.connect(("127.0.0.1", 1))
            assert scope.cancelled_caught
            assert client.fileno() == -1

        monkeypatch.setattr(trior.lowlevel, "wait_writable", wait_writable)
        with trior.socket.from_stdlib_socket(PendingConnect()) as client:
            async with trior.open_nursery() as nursery:
                nursery.start_soon(connect)
                await entered_wait.wait()
                scope.cancel()

    trior.run(main)


def test_connect_reports_pending_socket_error(monkeypatch):
    class RefusedSocket(socket.socket):
        def connect(self, address):
            raise BlockingIOError(errno.EINPROGRESS, "connection in progress")

        def getsockopt(self, level, option):
            assert (level, option) == (socket.SOL_SOCKET, socket.SO_ERROR)
            return errno.ECONNREFUSED

    async def main():
        async def wait_writable(sock):
            assert sock is client

        monkeypatch.setattr(trior.lowlevel, "wait_writable", wait_writable)
        with trior.socket.from_stdlib_socket(RefusedSocket()) as client:
            with pytest.raises(ConnectionRefusedError) as raised:
                await client.connect(("127.0.0.1", 1))
            assert raised.value.errno == errno.ECONNREFUSED

    trior.run(main)
