"""Compare Linux reactor modes in fresh processes running Python coroutines."""
import json
import os
from pathlib import Path
import random
import socket
import statistics
import subprocess
import sys
import time


def idle_sample():
    import trior

    async def measure():
        reader, writer = socket.socketpair()
        blocked, peer = socket.socketpair()
        with reader, writer, blocked, peer:
            writer.sendall(b"x")
            await trior.lowlevel.wait_readable(reader)
            # Leave reader readable while a different fd is actively monitored.
            async with trior.open_nursery() as nursery:
                nursery.start_soon(trior.lowlevel.wait_readable, blocked)
                await trior.lowlevel.checkpoint()
                start, cpu = time.perf_counter(), time.process_time()
                await trior.sleep(0.5)
                sample = [time.perf_counter() - start, time.process_time() - cpu]
                nursery.cancel_scope.cancel()
            return sample

    print(json.dumps({"samples": [trior.run(measure)]}))


def main():
    cpu = min(os.sched_getaffinity(0))
    os.sched_setaffinity(0, {cpu})
    for script, rounds in [("bench_io.py", 50), ("bench_sparse_io.py", 3000), ("idle", 0)]:
        samples = []
        orders = [("default", "epoll-oneshot"), ("epoll-oneshot", "default")] * 8
        random.Random(2316).shuffle(orders)
        for order in orders:
            pair = {}
            for mode in order:
                if script == "idle":
                    args = [sys.executable, __file__, "--idle-sample"]
                else:
                    args = [sys.executable, str(Path(__file__).with_name(script)), "trior",
                            "--count", "600", "--rounds", str(rounds), "--repeat", "1"]
                output = subprocess.check_output(
                    args,
                    env=dict(os.environ, TRIOR_REACTOR=mode),
                )
                pair[mode] = json.loads(output)["samples"][0]
            samples.append(pair)
        cpu_change = statistics.median(
            100 * (row["epoll-oneshot"][1] / row["default"][1] - 1) for row in samples
        )
        print(json.dumps(dict(workload=script, cpu=cpu, paired_cpu_change=cpu_change,
                              wall_cpu_samples=samples)), flush=True)


if __name__ == "__main__":
    if sys.argv[1:] == ["--idle-sample"]:
        idle_sample()
    else:
        main()
