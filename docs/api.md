# API overview

Trior is an experimental runtime for CPython 3.12. Linux x86_64 (epoll)
and macOS ARM64 (kqueue) run the project's regression suite. Both platforms
also exercise the poll backend. See the [README](../README.md) to build
Trior locally.

## Implemented APIs

The compatibility target is Trio 0.35.0. This table describes Trior's current
API surface. The [technical handoff](HANDOFF.md#verified-scope-and-current-limitations)
tracks compatibility gaps and the cases covered by regression tests.

| Area | APIs |
|---|---|
| Run and timers | `run`, `current_time`, `sleep`, `sleep_until`, `sleep_forever` |
| Nurseries | `open_nursery`, `Nursery.start_soon`, `Nursery.start`, `Nursery.cancel_scope`, `TaskStatus.started`, `TASK_STATUS_IGNORED` |
| Cancellation | `CancelScope` with `cancel()`, `deadline`, `shield`, `cancel_called` and `cancelled_caught`; `Cancelled` |
| Synchronization | `Event` (`set`, `is_set`, `wait`); `Lock` and `Semaphore` (`acquire`, `acquire_nowait`, `release`, async context managers); `Lock.locked`, `Semaphore.value`, `Semaphore.max_value` |
| Worker threads | `to_thread.run_sync`, `to_thread.current_default_thread_limiter`, `CapacityLimiter` |
| Memory channels | `open_memory_channel`, `MemorySendChannel` (`send`, `send_nowait`), `MemoryReceiveChannel` (`receive`, `receive_nowait`, async iteration); both endpoints support `clone`, `close`, `aclose` and context managers |
| Checkpoints and descriptor readiness | `trior.checkpoint`; under `trior.lowlevel`, `checkpoint`, `checkpoint_if_cancelled`, `cancel_shielded_checkpoint`, `wait_readable`, `wait_writable` and `notify_closing` |
| Socket facade | Under `trior.socket`, `socket`, `socketpair`, `from_stdlib_socket` and `SocketType`. Async operations include `recv`, `recv_into`, `send` and `accept`. Synchronous operations include `bind`, `listen`, `getsockname`, `setsockopt`, `shutdown`, `fileno`, `close` and context managers. |
| Address resolution | `await trior.socket.getaddrinfo(host, port, family=0, type=0, proto=0, flags=0)` and `await trior.socket.getnameinfo(sockaddr, flags)`. Forward and reverse lookups share a limit of eight blocking workers per run, independent of the default thread limiter. Cancellation abandons an in-flight OS lookup. Custom resolvers are pending. |
| Connected streams | Wrap a connected stream socket with `SocketStream(sock)`. Supports `send_all`, `receive_some`, `wait_send_all_might_not_block`, `send_eof`, `aclose` and async context management. |
| Listening streams | `SocketListener(sock)` owns a listening stream socket. `accept()` returns a `SocketStream`; `aclose()` closes the listener. Supports async context management. |
| Resource and channel exceptions | `BusyResourceError`, `ClosedResourceError`, `BrokenResourceError`, `WouldBlock`, `EndOfChannel` |

Nursery methods accept the `name` argument. Task name tracking and startup
into a non-ancestor nursery are still pending.

Socket objects support `await sock.connect((numeric_ip, port))` for IPv4 and IPv6. Use an integer port and a numeric scope ID in the IPv6 tuple for scoped addresses. Cancellation closes the connecting socket.

`await open_tcp_listeners(port, *, host=None, backlog=None)` returns listening sockets wrapped in `SocketListener` objects. It accepts numeric IPv4/IPv6 addresses (text or bytes); omitting the host binds wildcard addresses. With port 0, read each assigned port from `listener.socket.getsockname()`. Hostname resolution is planned for Stage 22.

`await open_tcp_stream(host, port, *, happy_eyeballs_delay=0.25, local_address=None)` returns a connected `SocketStream`. Supply a hostname or numeric IP (str or bytes), an integer port, and optionally a numeric source IP. For multiple addresses the client gives the other address family the second attempt when available. It starts the next attempt after 250 ms by default, or immediately when the preceding attempt fails. Set `happy_eyeballs_delay` in seconds; `None` selects the default. The first successful connection wins.

## Planned APIs

These entries use Trio API names to describe the target scope.

| Stage | Target scope |
|---|---|
| [22 · DNS and connection fallback](ROADMAP.md#follow-up-details) | Hostname-based listeners for hostname-based connections |
| [25 · Thread bridge](ROADMAP.md#follow-up-details) | Callbacks into the event loop under `trio.from_thread` |

Guest mode (`trio.lowlevel.start_guest_run`) and instrumentation
(`trio.abc.Instrument` and `trio.lowlevel.add_instrument` / `remove_instrument`) are open compatibility gaps.
The [roadmap](ROADMAP.md) tracks the broader compatibility work.

## Starting and joining tasks

Call `trior.run(async_fn, *args)` from synchronous code. It runs the
coroutine to completion and returns its result. Inside it,
`async with trior.open_nursery()` groups child tasks and waits for them
before exiting. Use `nursery.start_soon()` to schedule a child, or
`await nursery.start()` to wait for a child to signal readiness.

```python
import trior


async def worker(*, task_status=trior.TASK_STATUS_IGNORED):
    task_status.started("ready")
    await trior.sleep(0.01)


async def main():
    async with trior.open_nursery() as nursery:
        status = await nursery.start(worker)
        print(status)


trior.run(main)
```

## Passing data between tasks

`trior.open_memory_channel(capacity)` returns a send and a receive
endpoint. Use capacity `0` for an unbuffered handoff. A receiver using
`async for` stops once all send endpoints are closed and any buffered
values have been consumed.

```python
import trior


async def produce(send):
    async with send:
        await send.send("hello")


async def main():
    send, receive = trior.open_memory_channel(0)
    async with trior.open_nursery() as nursery:
        nursery.start_soon(produce, send)
        async with receive:
            async for message in receive:
                print(message)


trior.run(main)
```

## Calling a blocking function

Use a worker thread when an async task needs to call a synchronous I/O function.

```python
from pathlib import Path

import trior


async def main():
    return await trior.to_thread.run_sync(Path("README.md").read_bytes)


data = trior.run(main)
```

The default limiter allows up to 40 workers per run. Pass `limiter=` to set a
separate concurrency budget. A task waiting for a token can be cancelled before
its function starts. Once the worker starts, the default is to wait for its
result even if the calling task is cancelled. With `abandon_on_cancel=True`,
cancellation lets the task leave while the worker continues. The worker retains
its token until completion. If the run exits first, the release callback is skipped.

A run reuses up to eight idle daemon threads. The limiter controls how many
workers may run concurrently. Each call gets a fresh copy of its task context
and a separate socket pair for completion. Values in `threading.local()` can
persist between calls on the same worker. Closing the run wakes idle workers
to exit and lets busy abandoned workers exit after their calls finish. Worker-to-loop calls
under `from_thread` remain future work. For implicit task borrowers,
`CapacityLimiter.statistics().borrowers` exposes Trior's opaque task keys.
