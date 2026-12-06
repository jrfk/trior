"""Fixed-rate loopback TCP with 600 persistent clients, timeouts and reconnects."""
import json
import math
import os
import random
import statistics
import subprocess
import sys
import time

import trior


CLIENTS = 600
ROUNDS = 20
PERIOD = 0.100


async def sample():
    listener, = await trior.open_tcp_listeners(0, host="127.0.0.1")
    port = listener.socket.getsockname()[1]
    start_gate = trior.Event()
    ready = trior.Event()
    done = trior.Event()
    latencies = []
    ready_count = done_count = cancelled = reconnected = 0

    async def echo(stream):
        async with stream:
            while data := await stream.receive_some(64):
                await stream.send_all(data)

    async def accept(nursery):
        while True:
            nursery.start_soon(echo, await listener.accept())

    async def worker(index):
        nonlocal ready_count, done_count, cancelled, reconnected
        stream = await trior.open_tcp_stream("127.0.0.1", port)
        try:
            await stream.send_all(b"w")
            assert await stream.receive_some(1) == b"w"
            ready_count += 1
            if ready_count == CLIENTS:
                ready.set()
            await start_gate.wait()
            for step in range(ROUNDS):
                due = origin + PERIOD * (step + index / CLIENTS)
                await trior.sleep_until(due)
                sequence = step * CLIENTS + index
                if sequence % 16 == 0:
                    with trior.CancelScope(deadline=trior.current_time() + 0.001) as scope:
                        await stream.receive_some(1)
                    assert scope.cancelled_caught
                    cancelled += 1
                if sequence % 32 == 1:
                    await stream.aclose()
                    stream = await trior.open_tcp_stream("127.0.0.1", port)
                    reconnected += 1
                payload = bytes([sequence % 256])
                await stream.send_all(payload)
                assert await stream.receive_some(1) == payload
                latencies.append(1000 * (trior.current_time() - due))
            done_count += 1
            if done_count == CLIENTS:
                done.set()
            # Keep normal teardown outside the measured interval.
            await trior.sleep_forever()
        finally:
            await stream.aclose()

    async with listener, trior.open_nursery() as nursery:
        nursery.start_soon(accept, nursery)
        for index in range(CLIENTS):
            nursery.start_soon(worker, index)
        await ready.wait()
        origin = trior.current_time()
        wall, cpu = time.perf_counter(), time.process_time()
        start_gate.set()
        await done.wait()
        elapsed, used = time.perf_counter() - wall, time.process_time() - cpu
        nursery.cancel_scope.cancel()

    assert (len(latencies), cancelled, reconnected) == (12000, 750, 375)
    latencies.sort()
    return dict(exchanges=len(latencies), cancelled=cancelled, reconnects=reconnected,
                wall_s=elapsed, cpu_s=used, occupancy=100 * used / elapsed,
                **{f"p{q}_ms": latencies[math.ceil(len(latencies) * q / 100) - 1]
                   for q in (50, 95, 99)})


def compare():
    cpu = min(os.sched_getaffinity(0))
    os.sched_setaffinity(0, {cpu})
    orders = [("default", "epoll-oneshot"), ("epoll-oneshot", "default")] * 8
    random.Random(2317).shuffle(orders)
    samples = []
    for order in orders:
        pair = {}
        for mode in order:
            output = subprocess.check_output(
                [sys.executable, __file__, "--sample"], timeout=60,
                env=dict(os.environ, TRIOR_REACTOR=mode),
            )
            pair[mode] = json.loads(output)
        print(json.dumps({"mixed_pair": pair}), flush=True)
        samples.append(pair)
    summary = {
        key: statistics.median(100 * (p["epoll-oneshot"][key] / p["default"][key] - 1)
                               for p in samples)
        for key in ("cpu_s", "p95_ms", "p99_ms")
    }
    print(json.dumps({"mixed_paired_change_pct": summary, "cpu": cpu}), flush=True)


if __name__ == "__main__":
    if sys.argv[1:] == ["--sample"]:
        print(json.dumps(trior.run(sample)))
    else:
        compare()
