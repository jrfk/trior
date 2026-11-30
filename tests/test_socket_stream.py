import socket

import pytest
import trio
import trior


@pytest.mark.parametrize("api", [trio, trior])
def test_half_close_and_backpressure(api):
    async def main():
        a, b = api.socket.socketpair()
        payload = bytes(range(256)) * 1024
        a.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        async with api.SocketStream(a) as sender, api.SocketStream(b) as receiver:
            async def write():
                await sender.wait_send_all_might_not_block()
                await sender.send_all(payload)
                await sender.send_eof()
                await sender.send_eof()

            async with api.open_nursery() as nursery:
                nursery.start_soon(write)
                received = bytearray()
                while chunk := await receiver.receive_some(4096):
                    received.extend(chunk)
                assert received == payload
            await receiver.send_all(b"x")
            assert await sender.receive_some() == b"x"
            with pytest.raises(api.ClosedResourceError):
                await sender.send_all(b"x")
        assert a.fileno() == b.fileno() == -1

    api.run(main)


@pytest.mark.parametrize("api", [trio, trior])
def test_cancelled_writer_releases_send_side(api):
    async def main():
        a, b = api.socket.socketpair()
        a.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        async with api.SocketStream(a) as stream, api.SocketStream(b) as peer:
            async def writer():
                await stream.send_all(bytes(1024 * 1024))

            async with api.open_nursery() as nursery:
                nursery.start_soon(writer)
                await peer.receive_some(1)
                with pytest.raises(api.BusyResourceError):
                    await stream.send_all(b"")
                nursery.cancel_scope.cancel()
            await stream.send_all(b"")
            with pytest.raises(ValueError):
                await stream.receive_some(0)

    api.run(main)


@pytest.mark.parametrize("api", [trio, trior])
@pytest.mark.parametrize("how", [socket.SHUT_WR, socket.SHUT_RDWR])
def test_stream_observes_socket_shutdown(api, how):
    async def main():
        a, b = api.socket.socketpair()
        with b:
            async with api.SocketStream(a) as stream:
                stream.socket.shutdown(how)
                for payload in (b"", b"x"):
                    with pytest.raises(api.ClosedResourceError):
                        await stream.send_all(payload)

    api.run(main)
