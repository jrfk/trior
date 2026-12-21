"""Run once per fresh process, e.g. python benchmarks/bench_from_thread.py trior."""

import importlib
import statistics
import sys
import time

api = importlib.import_module(sys.argv[1])


async def echo(value):
    await api.lowlevel.checkpoint()
    return value


def worker(token=None):
    if "--async" in sys.argv:
        call, callback, count = api.from_thread.run, echo, 3000
    else:
        call, callback, count = api.from_thread.run_sync, int, 1000
    kwargs = {} if token is None else {"trio_token": token}
    assert call(callback, 42, **kwargs) == 42
    wall = time.perf_counter()
    cpu = time.process_time()
    time.sleep(0.25)
    idle = time.process_time() - cpu
    elapsed = time.perf_counter() - wall
    samples = []
    start_wall = time.perf_counter()
    cpu = time.process_time()
    for i in range(count):
        start = time.perf_counter_ns()
        result = call(callback, i, **kwargs)
        samples.append(time.perf_counter_ns() - start)
        assert result == i
    active = time.process_time() - cpu
    wall = time.perf_counter() - start_wall
    print(api.__name__, f"wall_ms={wall * 1000:.3f}", call.__name__, f"active_cpu_ms={active * 1000:.3f}", f"idle_wall_ms={elapsed * 1000:.3f}",
          f"idle_cpu_ms={idle * 1000:.3f}", f"roundtrips={len(samples)}",
          f"p50_us={statistics.median(samples) / 1000:.2f}",
          f"p99_us={sorted(samples)[len(samples) * 99 // 100 - 1] / 1000:.2f}")


async def external(pool):
    token = api.lowlevel.current_trio_token()
    done = api.Event()

    def run():
        try:
            worker(token)
        finally:
            api.from_thread.run_sync(done.set, trio_token=token)

    future = pool.submit(run)
    await done.wait()
    return future


if "--external" in sys.argv:
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(1) as pool:
        api.run(external, pool).result()
else:
    api.run(api.to_thread.run_sync, worker)
