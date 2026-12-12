"""Linux resource-lifetime probe for mixed DNS and worker cancellation."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import threading
import time
from unittest.mock import patch

import trior


def snapshot():
    status = Path("/proc/self/status").read_text().splitlines()
    rss = next(line for line in status if line.startswith("VmRSS:"))
    return {
        "rss_kib": int(rss.split()[1]),
        "threads": len(os.listdir("/proc/self/task")),
        "fds": len(os.listdir("/proc/self/fd")),
    }


@contextmanager
def local_jobs():
    # Identities 0..3 use the DNS API and 4..7 call run_sync directly.
    # The numeric-only probe fails locally. The worker lookup resolves a
    # numeric loopback address; no network or resolver configuration is needed.
    real_lookup = socket.getaddrinfo
    complete = threading.Event()
    abandoned = threading.Event()
    reader, writer = socket.socketpair()

    def block(i):
        writer.sendall(b"x")
        gate = abandoned if i % 2 == 0 else complete
        if not gate.wait(10):
            raise TimeoutError("worker gate stayed closed")
        return i

    def lookup(host, port, family, kind, proto, flags):
        if flags & socket.AI_NUMERICHOST:
            raise socket.gaierror(socket.EAI_NONAME, "numeric lookup")
        block(port)
        return real_lookup("127.0.0.1", port, family, kind, proto, flags)

    with reader, writer, patch.object(socket, "getaddrinfo", lookup):
        try:
            yield block, reader, complete, abandoned
        finally:
            abandoned.set()
            complete.set()


async def batch(jobs):
    block, reader, complete, _ = jobs
    scopes = {}
    returned = []
    cancelled = []

    async def call(i):
        with trior.CancelScope() as scope:
            scopes[i] = scope
            if i < 4:
                rows = await trior.socket.getaddrinfo(
                    "worker.invalid", i, socket.AF_INET, socket.SOCK_STREAM
                )
                result = rows[0][4][1]
            else:
                result = await trior.to_thread.run_sync(block, i, abandon_on_cancel=True)
            returned.append(result)
        if scope.cancelled_caught:
            cancelled.append(i)

    async with trior.open_nursery() as nursery:
        for i in range(8):
            nursery.start_soon(call, i)
        received = 0
        while received < 8:
            await trior.lowlevel.wait_readable(reader)
            received += len(reader.recv(8 - received))
        busy = snapshot()
        for i in (0, 2, 4, 6):
            scopes[i].cancel()
        complete.set()

    assert sorted(cancelled) == [0, 2, 4, 6]
    assert sorted(returned) == [1, 3, 5, 7]
    return busy


def emit(index, phase, counts):
    print(json.dumps({"batch": index, "phase": phase, **counts}))


async def warm(n):
    # Initialize the lazily opened native poller before taking its fd baseline.
    await trior.to_thread.run_sync(int)
    idle_fds = snapshot()["fds"]
    for i in range(n):
        with local_jobs() as jobs:
            busy = await batch(jobs)
        deadline = time.monotonic() + 5
        while snapshot()["fds"] > idle_fds:
            if time.monotonic() > deadline:
                raise TimeoutError("completion descriptors remained after workers finished")
            await trior.sleep(0.001)
        emit(i + 1, "busy", busy)
        emit(i + 1, "settled", snapshot())


def settle(baseline):
    deadline = time.monotonic() + 5
    while True:
        counts = snapshot()
        if all(counts[k] == baseline[k] for k in ("threads", "fds")):
            return counts
        if time.monotonic() >= deadline:
            raise TimeoutError(f"expected {baseline}, observed {counts}")
        time.sleep(0.001)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("warm", "fresh"))
    parser.add_argument("--batches", type=int, default=1000)
    args = parser.parse_args()
    if args.batches < 1:
        parser.error("batches must be positive")
    baseline = snapshot()
    emit(0, "baseline", baseline)
    start = time.monotonic()
    cpu = time.process_time()
    if args.mode == "warm":
        trior.run(warm, args.batches)
    else:
        for i in range(1, args.batches + 1):
            with local_jobs() as jobs:
                emit(i, "busy", trior.run(batch, jobs))
                # Four abandoned workers are still blocked as run() returns.
            emit(i, "settled", settle(baseline))
    emit(args.batches, "end", settle(baseline))
    print(json.dumps({"wall_s": time.monotonic() - start, "cpu_s": time.process_time() - cpu}))


if __name__ == "__main__":
    main()
