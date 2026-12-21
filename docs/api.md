# API overview

Trior is an experimental runtime for CPython 3.12. Linux x86_64 (epoll)
and macOS ARM64 (kqueue) run the project's regression suite. Both platforms
also exercise the poll backend. See the [README](../README.md) to build
Trior locally.

## Implemented APIs

The table lists public entry points on main (0.3.0 plus unreleased changes). Names are relative to
`trior`. The compatibility target is Trio 0.35.0. Coverage varies by method
and argument. See [planned APIs](#planned-apis) for known gaps.

| Area | Available API | Scope |
|---|---|---|
| Run and timers | `run(async_fn, *args)`, `current_time()`, `sleep()`, `sleep_until()`, `sleep_forever()` | One run per calling thread at a time |
| Nurseries | `open_nursery()`, `Nursery.start_soon()`, `Nursery.start()`, `Nursery.cancel_scope`, `TaskStatus.started()`, `TASK_STATUS_IGNORED` | [Startup handshake](#starting-and-joining-tasks). Both start methods accept `name` but do not track it. |
| Cancellation | `CancelScope`, `Cancelled` | `cancel()`, `deadline`, `shield`, `cancel_called`, `cancelled_caught` |
| Synchronization | `Event`, `Lock`, `Semaphore` | Events support `set()`, `is_set()` and `wait()`. Locks and semaphores support `acquire()`, `acquire_nowait()`, `release()` and async context management. Also available are `Lock.locked()`, `Semaphore.value` and `Semaphore.max_value`. |
| Capacity | `CapacityLimiter`, `CapacityLimiterStatistics` | [Task and borrower operations](#limiting-concurrency) |
| Worker callbacks (unreleased) | `from_thread.run_sync()`, `from_thread.run()`, [`from_thread.check_cancelled()`](#checking-for-cancellation-in-a-worker), `RunFinishedError` | Only workers can check cancellation. See [callbacks](#calling-back-into-the-loop). |
| External threads (unreleased) | `lowlevel.current_trio_token()`, `lowlevel.TrioToken` | [Explicit `trio_token=`](#external-threads) for both blocking callback APIs |
| Worker threads | `to_thread.run_sync()`, `to_thread.current_default_thread_limiter()` | [Worker calls](#calling-a-blocking-function) support `thread_name`, `abandon_on_cancel` and `limiter`. |
| Memory channels | `open_memory_channel(max_buffer_size)`, `MemorySendChannel`, `MemoryReceiveChannel` | `send()`, `send_nowait()`, `receive()`, `receive_nowait()` and async receive iteration. Both endpoints support `clone()`, `close()`, `aclose()` and context managers. |
| Checkpoints | `checkpoint()`, `lowlevel.checkpoint()`, `lowlevel.checkpoint_if_cancelled()`, `lowlevel.cancel_shielded_checkpoint()` | The top-level `checkpoint` is a Trior convenience alias. |
| Descriptor readiness | `lowlevel.wait_readable()`, `lowlevel.wait_writable()`, `lowlevel.notify_closing()` | Unix descriptors, one waiter per direction |
| Sockets | `socket.socket()`, `socket.socketpair()`, `socket.from_stdlib_socket()`, `socket.SocketType` | Async `connect()`, `recv()`, `recv_into()`, `send()` and `accept()`. Synchronous `bind()`, `listen()`, `getsockname()`, `setsockopt()`, `shutdown()`, `fileno()`, `close()` and context management. |
| DNS | `socket.getaddrinfo()`, `socket.getnameinfo()` | [Forward and reverse lookups](#dns-and-tcp) share a separate limiter. |
| TCP clients | `open_tcp_stream()`, `SocketStream` | Hostnames and numeric IPs. Streams support `send_all()`, `receive_some()`, `wait_send_all_might_not_block()`, `send_eof()`, `aclose()` and async context management. |
| TCP listeners | `open_tcp_listeners()`, `SocketListener` | `accept()` returns a `SocketStream`. Listeners support `aclose()` and async context management. |
| Resource and channel exceptions | `BusyResourceError`, `ClosedResourceError`, `BrokenResourceError`, `WouldBlock`, `EndOfChannel` | See [channel usage](#passing-data-between-tasks). |

## DNS and TCP

`await trior.socket.getaddrinfo(host, port, family=0, type=0, proto=0, flags=0)`
tries numeric resolution first. Blocking lookups and
`await trior.socket.getnameinfo(sockaddr, flags)` share eight slots per run,
independent of the default worker limiter. Cancellation stops waiting while
an in-flight OS lookup continues. See the [resolver tests](../tests/test_resolver.py).

Socket objects support `await sock.connect((numeric_ip, port))` for IPv4 and IPv6. Use an integer port and a numeric scope ID in the IPv6 tuple for scoped addresses. Cancellation closes the connecting socket.

`await open_tcp_listeners(port, *, host=None, backlog=None)` returns listening sockets wrapped in `SocketListener` objects. A hostname (text or bytes) is resolved asynchronously. The helper opens a listener for each usable result. Numeric IPv4/IPv6 addresses are also supported, and omitting the host binds wildcard addresses. With port 0, read each assigned port from `listener.socket.getsockname()`.

`await open_tcp_stream(host, port, *, happy_eyeballs_delay=0.25, local_address=None)` returns a connected `SocketStream`. Supply a hostname or numeric IP (str or bytes), an integer port, and optionally a numeric source IP. For multiple addresses the client gives the other address family the second attempt when available. It starts the next attempt after 250 ms by default, or immediately when the preceding attempt fails. Set `happy_eyeballs_delay` in seconds; `None` selects the default. The first successful connection wins.

## Planned APIs

The names below refer to Trio 0.35.0. This is a selected list of gaps and
candidates for future work. The [roadmap](ROADMAP.md#next-steps) gives the
current priorities.

| Area | Missing or partial behavior |
|---|---|
| Worker callbacks | `TrioToken.run_sync_soon()` and idempotent submissions |
| Timeouts | `move_on_after()`, `move_on_at()`, `fail_after()`, `fail_at()`, `TooSlowError`. Use `CancelScope(deadline=...)` for absolute deadlines today. |
| Tasks and nurseries | Task name tracking, `lowlevel.current_task()` and startup into a non-ancestor nursery |
| Synchronization | `Condition`, `StrictFIFOLock` and more statistics APIs |
| Networking | Custom DNS resolvers, `serve_tcp()`, `serve_listeners()` and TLS streams |
| Files and processes | `open_file()`, `wrap_file()`, `run_process()` |
| Embedding and instrumentation | `lowlevel.start_guest_run()`, `abc.Instrument`, `lowlevel.add_instrument()`, `lowlevel.remove_instrument()` |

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

`trior.open_memory_channel(max_buffer_size)` returns a send and a receive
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

## Limiting concurrency

Use `async with limiter` for a task-owned token. A `CapacityLimiter` also
supports `acquire()`, `acquire_nowait()` and `release()`. For an explicit
borrower, use `acquire_on_behalf_of()`, `acquire_on_behalf_of_nowait()` and
`release_on_behalf_of()`. Each borrower can hold one token.

Set `total_tokens` to change capacity. Read `borrowed_tokens` and
`available_tokens` for current usage. `statistics()` returns a
`CapacityLimiterStatistics` snapshot with total and borrowed counts,
`borrowers` and `tasks_waiting`. Implicit task borrowers appear as opaque
Trior task keys. See the [capacity tests](../tests/test_capacity.py).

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
to exit and lets busy abandoned workers exit after their calls finish.

## Calling back into the loop

From a worker started by `to_thread.run_sync()`, call
`trior.from_thread.run_sync(sync_fn, *args)` to execute a short synchronous
function on the loop thread. The worker blocks until it gets the return value
or exception. The callback receives a copy of the worker's context.

```python
import trior


def worker(event):
    trior.from_thread.run_sync(event.set)


async def main():
    event = trior.Event()
    await trior.to_thread.run_sync(worker, event)
    await event.wait()


trior.run(main)
```

By default, callbacks reuse the waiting task. With `abandon_on_cancel=True`,
a separate watcher runs callbacks from the outset. Do not block the loop. An abandoned worker calling
back after shutdown gets `RunFinishedError`. Calls outside Trior workers
require an [explicit token](#external-threads).

Use `trior.from_thread.run(async_fn, *args)` for an async function. Pass the
function itself. The worker waits while the loop continues running other tasks.

```python
import trior


async def read_value(value):
    await trior.sleep(0)
    return value


def worker():
    return trior.from_thread.run(read_value, 42)


assert trior.run(trior.to_thread.run_sync, worker) == 42
```

Trior runs the coroutine using a copy of the worker's context.
The worker receives its result or exception directly. Cancellation can reach
the callback at a checkpoint even when the worker wait is shielded by default.
Do not rely on task identity. A worker still holds its capacity token during
the call. Waiting for another worker on the same exhausted limiter can deadlock.

## External threads

Capture a token inside the run and pass it to a thread you manage.
Both calls block the submitting thread. Never join that thread on the
loop while it may be waiting for a callback.

```python
from concurrent.futures import ThreadPoolExecutor
import trior


async def main(pool):
    ready = trior.Event()
    token = trior.lowlevel.current_trio_token()
    future = pool.submit(trior.from_thread.run_sync, ready.set, trio_token=token)
    await ready.wait()
    return future


with ThreadPoolExecutor(1) as pool:
    trior.run(main, pool).result()
```

Use `trior.from_thread.run(async_fn, *args, trio_token=token)` for async
callbacks. An explicit token targets the run's private nursery even if
the caller is a worker. Each callback receives a copy of the caller's
context. The watcher does not retain the first token caller's application
context. A token belongs to one run. At shutdown, queued calls that
have not started can raise `RunFinishedError`, as do calls after exit.
Running async callbacks receive cancellation at checkpoints. Do not
rely on the ordering of submissions racing with shutdown.

## Checking for cancellation in a worker

Call `trior.from_thread.check_cancelled()` between units of synchronous
work inside a `to_thread.run_sync()` worker. It returns `None` or raises
`trior.Cancelled` if the caller is effectively cancelled. Calling it
outside a Trior worker raises `RuntimeError`.

```python
import trior


def process(items, handle):
    for item in items:
        trior.from_thread.check_cancelled()
        handle(item)


async def main(items, handle):
    await trior.to_thread.run_sync(process, items, handle)
```

The default wait for the worker is shielded, but the worker can still see
caller cancellation. Application shields and deadlines apply. A cancellation hidden by a shield before a host callback returns does not
reach the waiting worker. Once the worker receives a cancellation,
re-enabling a shield does not retract it for that job. With
`abandon_on_cancel=True`, the worker can still check after its caller
has stopped waiting. Checks do not interrupt a blocking call or yield to
another task. Use a bounded unit of work rather than a busy loop.
