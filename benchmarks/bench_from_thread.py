"""Run once per fresh process, e.g. python benchmarks/bench_from_thread.py trior."""

import importlib
import statistics
import sys
import time

api = importlib.import_module(sys.argv[1])


def worker():
    call = api.from_thread.run_sync
    assert call(int, "42") == 42
    wall = time.perf_counter()
    cpu = time.process_time()
    time.sleep(0.25)
    idle = time.process_time() - cpu
    elapsed = time.perf_counter() - wall
    samples = []
    for i in range(1000):
        start = time.perf_counter_ns()
        result = call(int, i)
        samples.append(time.perf_counter_ns() - start)
        assert result == i
    print(api.__name__, f"idle_wall_ms={elapsed * 1000:.3f}",
          f"idle_cpu_ms={idle * 1000:.3f}", f"roundtrips={len(samples)}",
          f"p50_us={statistics.median(samples) / 1000:.2f}",
          f"p99_us={sorted(samples)[989] / 1000:.2f}")


api.run(api.to_thread.run_sync, worker)
