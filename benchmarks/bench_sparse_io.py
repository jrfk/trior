"""Fixed work: many idle descriptors, one active socket round trip at a time."""
import argparse
import importlib
import json
import os
import socket
import statistics
import time

def trial(api, count, rounds, phase_samples=None):
    marks = []

    def mark(name):
        if phase_samples is not None:
            marks.append((name, time.perf_counter(), time.process_time()))

    async def main():
        mark("runtime_start")
        pairs = [socket.socketpair() for _ in range(count)]
        for a, b in pairs:
            a.setblocking(False)
            b.setblocking(False)
        mark("socket_setup")
        async def idle(a):
            await api.lowlevel.wait_readable(a)
        try:
            async with api.open_nursery() as n:
                for a, b in pairs[1:]:
                    n.start_soon(idle, a)
                await api.sleep(0.01)
                mark("park_waiters")
                a, b = pairs[0]
                for _ in range(rounds):
                    b.send(b"x")
                    await api.lowlevel.wait_readable(a)
                    assert a.recv(1) == b"x"
                mark("delivery")
                n.cancel_scope.cancel()
            mark("cancel_and_join")
        finally:
            for a, b in pairs:
                a.close()
                b.close()
            mark("socket_close")
    start, cpu = time.perf_counter(), time.process_time()
    api.run(main)
    wall_end, cpu_end = time.perf_counter(), time.process_time()
    if phase_samples is not None:
        marks.append(("runtime_exit", wall_end, cpu_end))
        phases = {}
        previous_wall, previous_cpu = start, cpu
        for name, wall, used in marks:
            phases[name] = {"wall_s": wall - previous_wall, "cpu_s": used - previous_cpu}
            previous_wall, previous_cpu = wall, used
        phase_samples.append(phases)
    return wall_end - start, cpu_end - cpu

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("module")
    p.add_argument("--count", type=int, default=600)
    p.add_argument("--rounds", type=int, default=3000)
    p.add_argument("--repeat", type=int, default=5)
    p.add_argument("--phases", action="store_true", help="include per-phase wall and CPU seconds")
    args = p.parse_args()
    api = importlib.import_module(args.module)
    phases = [] if args.phases else None
    samples = [trial(api, args.count, args.rounds, phases) for _ in range(args.repeat)]
    wall = statistics.median(x[0] for x in samples)
    cpu = statistics.median(x[1] for x in samples)
    result = dict(module=args.module, backend=os.environ.get("TRIOR_REACTOR", "default"),
        count=args.count, rounds=args.rounds, wall_s=wall, cpu_s=cpu,
        cpu_percent=100*cpu/wall, samples=samples)
    if phases is not None:
        result["phase_samples"] = phases
    print(json.dumps(result))
