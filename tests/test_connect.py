import socket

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
            listener.setblocking(False)
            with api.socket.socket(family) as client:
                await client.connect(listener.getsockname())
                peer, _ = listener.accept()
                with peer:
                    peer.sendall(b"x")
                    assert await client.recv(1) == b"x"

    api.run(main)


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
    async def main():
        with trior.socket.socket() as client:
            with pytest.raises(OSError):
                await client.connect(("example.invalid", 80))

    trior.run(main)
