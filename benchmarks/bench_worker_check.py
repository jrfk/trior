"""Measure repeated non-cancelled checks inside one long-lived worker."""

import importlib
import sys
import time

api = importlib.import_module(sys.argv[1])


def worker():
    check = api.from_thread.check_cancelled
    check()
    count = 500_000
    start = time.perf_counter()
    cpu = time.process_time()
    for _ in range(count):
        check()
    used = time.process_time() - cpu
    elapsed = time.perf_counter() - start
    print(api.__name__, f"checks={count} cpu_ms={used * 1000:.3f} wall_ms={elapsed * 1000:.3f}")


api.run(api.to_thread.run_sync, worker)
