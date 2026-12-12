import socket
import threading

import pytest
import trio
import trior


@pytest.mark.parametrize("api", [trio, trior])
def test_resolver_contract(api):
    async def main():
        for host in ("127.0.0.1", b"localhost", None):
            args = (host, 80, socket.AF_INET, socket.SOCK_STREAM)
            assert await api.socket.getaddrinfo(*args) == socket.getaddrinfo(*args)
        args = (("127.0.0.1", 80), socket.NI_NUMERICHOST | socket.NI_NUMERICSERV)
        assert await api.socket.getnameinfo(*args) == socket.getnameinfo(*args)
        with pytest.raises(socket.gaierror):
            await api.socket.getaddrinfo("invalid.example", 80, flags=socket.AI_NUMERICHOST)
        for call, args in [(api.socket.getnameinfo, args),
                           (api.socket.getaddrinfo, ("127.0.0.1", 80))]:
            with api.CancelScope() as scope:
                scope.cancel()
                await call(*args)
            assert scope.cancelled_caught

    api.run(main)


def test_numeric_lookup_skips_pool(monkeypatch):
    def unexpected(*args):
        pytest.fail("numeric lookup submitted to worker")

    monkeypatch.setattr(trior.to_thread, "run_sync", unexpected)
    assert trior.run(trior.socket.getaddrinfo, "127.0.0.1", 80)


@pytest.mark.parametrize("reverse", [False, True])
def test_cancel_during_resolution(monkeypatch, reverse):
    original = socket.getaddrinfo
    started, signal = socket.socketpair()
    release = threading.Event()
    finished = threading.Event()
    loop_thread = threading.get_ident()

    def lookup(*args):
        if not reverse and args[-1] & socket.AI_NUMERICHOST:
            return original(*args)
        assert threading.get_ident() != loop_thread
        if not reverse:
            assert args[0] == b"xn--fa-hia.invalid"
        signal.sendall(b"x")
        try:
            assert release.wait(5), "event loop did not cancel the waiter"
        finally:
            finished.set()
        raise socket.gaierror("late completion")

    name = "getnameinfo" if reverse else "getaddrinfo"
    monkeypatch.setattr(socket, name, lookup)

    async def main():
        async def resolve(*, task_status):
            with trior.CancelScope() as scope:
                task_status.started(scope)
                if reverse:
                    await trior.socket.getnameinfo(("127.0.0.1", 80), 0)
                else:
                    await trior.socket.getaddrinfo("faß.invalid", 80)
            assert scope.cancelled_caught

        async with trior.open_nursery() as nursery:
            scope = await nursery.start(resolve)
            await trior.lowlevel.wait_readable(started)
            scope.cancel()
        assert not finished.is_set()
        release.set()
        assert await trior.socket.getaddrinfo("127.0.0.1", 80)

    with started, signal:
        try:
            trior.run(main)
        finally:
            release.set()
    assert finished.wait(5)


def test_per_run_dns_budget_and_reuse(monkeypatch):
    original = trior.to_thread.run_sync
    observations = []

    async def record(function, *args, limiter, abandon_on_cancel):
        assert abandon_on_cancel
        assert limiter.total_tokens == 8
        assert limiter is not trior.to_thread.current_default_thread_limiter()
        observations.append(limiter)
        return await original(function, *args, limiter=limiter, abandon_on_cancel=True)

    monkeypatch.setattr(trior.to_thread, "run_sync", record)

    async def main():
        await trior.socket.getaddrinfo("localhost", 80)
        await trior.socket.getnameinfo(("127.0.0.1", 80), socket.NI_NUMERICHOST)

    trior.run(main)
    trior.run(main)
    assert observations[0] is observations[1]
    assert observations[2] is observations[3]
    assert observations[0] is not observations[2]
