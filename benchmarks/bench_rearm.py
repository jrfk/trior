"""Compare Linux reactor modes in fresh processes running Python coroutines."""
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import sys


def main():
    cpu = min(os.sched_getaffinity(0))
    os.sched_setaffinity(0, {cpu})
    for script, rounds in [("bench_io.py", 50), ("bench_sparse_io.py", 3000)]:
        samples = []
        orders = [("default", "epoll-oneshot"), ("epoll-oneshot", "default")] * 8
        random.Random(2316).shuffle(orders)
        for order in orders:
            pair = {}
            for mode in order:
                output = subprocess.check_output(
                    [sys.executable, str(Path(__file__).with_name(script)), "trior",
                     "--count", "600", "--rounds", str(rounds), "--repeat", "1"],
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
    main()
