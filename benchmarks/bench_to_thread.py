"""Measure blocking worker handoffs in one fresh process per invocation."""
import argparse
import importlib
import json
import time


def block(delay):
    cpu = time.process_time_ns()
    time.sleep(delay)
    wait_cpu = time.process_time_ns() - cpu
    return wait_cpu, time.perf_counter_ns()


async def sample(api, calls, delay):
    await api.to_thread.run_sync(block, 0)  # Warm up the bridge.
    wake_us = []
    sleep_cpu_ns = 0
    cpu_start = time.process_time_ns()
    start = time.perf_counter_ns()
    for _ in range(calls):
        cpu, finished = await api.to_thread.run_sync(block, delay)
        wake_us.append((time.perf_counter_ns() - finished) / 1_000)
        sleep_cpu_ns += cpu
    wall_ns = time.perf_counter_ns() - start
    cpu_ns = time.process_time_ns() - cpu_start
    return {
        "calls": calls,
        "delay_s": delay,
        "wall_ms": wall_ns / 1e6,
        "cpu_ms": cpu_ns / 1e6,
        "sleep_cpu_ms": sleep_cpu_ns / 1e6,
        "cpu_percent": cpu_ns / wall_ns * 100,
        "wake_us": wake_us,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime", choices=["trio", "trior"])
    parser.add_argument("--calls", type=int, default=20)
    parser.add_argument("--delay", type=float, default=0.025)
    args = parser.parse_args()
    if args.calls <= 0 or args.delay < 0:
        parser.error("calls must be positive and delay must be nonnegative")
    api = importlib.import_module(args.runtime)
    result = api.run(sample, api, args.calls, args.delay)
    print(json.dumps({"runtime": args.runtime, **result}))
