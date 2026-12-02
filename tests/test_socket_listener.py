import errno
import socket

import pytest
import trio
import trior


def listening_socket(api):
    raw = socket.socket()
    try:
        raw.bind(("127.0.0.1", 0))
        raw.listen()
        return api.socket.from_stdlib_socket(raw)
    except BaseException:
        raw.close()
        raise


@pytest.mark.parametrize("api", [trio, trior])
def test_cancel_accept_then_reuse_and_close_listener(api):
    async def main():
        sock = listening_socket(api)
        address = sock.getsockname()
        async with api.SocketListener(sock) as listener:
            assert listener.socket is sock

            async def waiter(*, task_status):
                with api.CancelScope() as scope:
                    task_status.started(scope)
                    await listener.accept()
                assert scope.cancelled_caught

            async with api.open_nursery() as nursery:
                scope = await nursery.start(waiter)
                scope.cancel()

            async with api.SocketStream(api.socket.socket()) as client:
                await client.socket.connect(address)
                async with await listener.accept() as server:
                    assert isinstance(server, api.SocketStream)
                    await listener.aclose()
                    with pytest.raises(api.ClosedResourceError):
                        await listener.accept()
                    await client.send_all(b"x")
                    assert await server.receive_some(1) == b"x"
                    await server.send_all(b"y")
                    assert await client.receive_some(1) == b"y"
        assert sock.fileno() == -1

    api.run(main)


@pytest.mark.parametrize("api", [trio, trior])
def test_close_wakes_accept(api):
    async def main():
        async with api.SocketListener(listening_socket(api)) as listener:
            async def waiter(*, task_status):
                task_status.started()
                with pytest.raises(api.ClosedResourceError):
                    await listener.accept()

            async with api.open_nursery() as nursery:
                await nursery.start(waiter)
                await listener.aclose()

    api.run(main)


@pytest.mark.parametrize("api", [trio, trior])
def test_reject_wrong_socket(api):
    async def main():
        with socket.socket() as raw, api.socket.socket(type=socket.SOCK_DGRAM) as udp:
            with pytest.raises(TypeError):
                api.SocketListener(raw)
            with pytest.raises(ValueError):
                api.SocketListener(udp)
            assert udp.fileno() >= 0

    api.run(main)


def test_transient_accept_error_then_resource_exhaustion(monkeypatch):
    async def main():
        async with trior.SocketListener(listening_socket(trior)) as listener:
            errors = iter([errno.ECONNABORTED, errno.EMFILE])

            async def failed_accept():
                raise OSError(next(errors), "accept failed")

            monkeypatch.setattr(listener.socket, "accept", failed_accept)
            with pytest.raises(OSError) as exc:
                await listener.accept()
            assert exc.value.errno == errno.EMFILE

    trior.run(main)
