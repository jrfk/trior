"""Time already-started tasks without socket I/O. Run with python bench_task_loop.py."""
import importlib
import json
import math
import os
import random
import subprocess
import sys
import time


def compute(value, iterations):
    for _ in range(iterations):
        value = (value * 33 + 17) & 0xffff
    return value


async def trial(api, case, iterations=0):
    tasks = 600
    rounds = 200 if case == "checkpoint" else 20
    gate, ready, done = api.Event(), api.Event(), api.Event()
    counts = [0] * tasks
    delays = []
    checksums = list(range(tasks))
    arrived = finished = 0

    async def worker(index):
        nonlocal arrived, finished
        arrived += 1
        if arrived == tasks:
            ready.set()
        await gate.wait()
        if case == "checkpoint":
            for _ in range(rounds):
                await api.lowlevel.checkpoint()
                counts[index] += 1
        else:
            phase = (index + 1) / tasks if case == "staggered" else 1
            for tick in range(rounds):
                due = epoch + (tick + phase) * 0.1
                await api.sleep_until(due)
                if iterations:
                    checksums[index] = compute(checksums[index], iterations)
                delays.append(1000 * (api.current_time() - due))
                counts[index] += 1
        finished += 1
        if finished == tasks:
            done.set()
        await api.sleep_forever()

    async with api.open_nursery() as nursery:
        for i in range(tasks):
            nursery.start_soon(worker, i)
        await ready.wait()
        epoch = api.current_time()
        wall, cpu = time.perf_counter(), time.process_time()
        gate.set()
        await done.wait()
        elapsed, used = time.perf_counter() - wall, time.process_time() - cpu
        nursery.cancel_scope.cancel()
    assert counts == [rounds] * tasks
    return dict(checksum=sum(checksums), wall_ms=elapsed * 1000, cpu_ms=used * 1000, occupancy=100 * used / elapsed,
                p99_ms=sorted(delays)[math.ceil(0.99 * len(delays)) - 1] if delays else None)


def compare(with_work=False):
    available = os.sched_getaffinity(0)
    os.sched_setaffinity(0, {1 if 1 in available else min(available)})
    cases = [("checkpoint", 0), ("staggered", 0), ("synchronized", 0)]
    if with_work:
        cases = [("staggered", iterations) for iterations in (0, 400, 1600)]
    for case, iterations in cases:
        orders = [("trio", "trior"), ("trior", "trio")] * (3 if with_work else 5)
        random.Random(7).shuffle(orders)
        for order in orders:
            pair = {}
            for module in order:
                sample = subprocess.check_output([sys.executable, __file__, module, case, str(iterations)])
                pair[module] = json.loads(sample)
            assert pair["trio"]["checksum"] == pair["trior"]["checksum"]
            print(json.dumps(dict(case=case, iterations=iterations, pair=pair)), flush=True)


if __name__ == "__main__":
    if len(sys.argv) == 1:
        compare()
    elif sys.argv[1:] == ["--with-work"]:
        compare(with_work=True)
    else:
        api = importlib.import_module(sys.argv[1])
        print(json.dumps(api.run(trial, api, sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 0)))
