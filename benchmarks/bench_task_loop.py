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
    compare_skew = case in ("uniform", "concentrated")
    peer_wake_delays = []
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
            phase = 1 if case == "synchronized" else (index + 1) / tasks
            peer = index % 100 != 0
            work = iterations
            if case == "concentrated":
                work = 0 if peer else iterations * 100
            for tick in range(rounds):
                due = epoch + (tick + phase) * 0.1
                await api.sleep_until(due)
                if compare_skew and peer:
                    peer_wake_delays.append(1000 * (api.current_time() - due))
                if work:
                    checksums[index] = compute(checksums[index], work)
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
    if compare_skew:
        assert len(peer_wake_delays) == 594 * rounds
    return dict(peer_wake_p99_ms=sorted(peer_wake_delays)[math.ceil(0.99 * len(peer_wake_delays)) - 1]
                if peer_wake_delays else None, checksum=sum(checksums), wall_ms=elapsed * 1000, cpu_ms=used * 1000, occupancy=100 * used / elapsed,
                p99_ms=sorted(delays)[math.ceil(0.99 * len(delays)) - 1] if delays else None)


def compare(with_work=False, skew=False):
    available = os.sched_getaffinity(0)
    os.sched_setaffinity(0, {1 if 1 in available else min(available)})
    cases = [("checkpoint", 0), ("staggered", 0), ("synchronized", 0)]
    if with_work:
        cases = [("staggered", iterations) for iterations in (0, 400, 1600)]
    if skew:
        cases = [("uniform", 400), ("concentrated", 400)]
    for case, iterations in cases:
        orders = [("trio", "trior"), ("trior", "trio")] * (3 if with_work or skew else 5)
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
    elif sys.argv[1:] == ["--skew"]:
        compare(skew=True)
    elif sys.argv[1:] == ["--with-work"]:
        compare(with_work=True)
    else:
        api = importlib.import_module(sys.argv[1])
        print(json.dumps(api.run(trial, api, sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 0)))
