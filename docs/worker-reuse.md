# Worker thread reuse

The three variants ran the same blocking callable on a worker while the event
loop waited for its completion. `PR18` is Trior at `a43f18e`, which starts a
thread per call. `reuse` is this change. Trio 0.35.0 provides a reference.

| Workload | Variant | Process CPU (ms) | Elapsed (ms) | One-core occupancy | Sleep-window CPU (ms) | Handoff p50 (µs) |
|---|---|---:|---:|---:|---:|---:|
| 100 × sleep(0) | PR18 | 7.725 | 12.988 | 59.666% | 2.586 | 22.7 |
| 100 × sleep(0) | reuse | 4.020 | 9.000 | 44.497% | 1.297 | 8.6 |
| 100 × sleep(0) | Trio | 6.584 | 11.492 | 57.290% | 1.513 | 25.5 |
| 20 × 25 ms | PR18 | 5.899 | 507.850 | 1.161% | 1.164 | 123.9 |
| 20 × 25 ms | reuse | 4.251 | 506.114 | 0.841% | 0.670 | 85.5 |
| 20 × 25 ms | Trio | 5.742 | 507.375 | 1.132% | 0.692 | 183.7 |
| 1 × 500 ms | PR18 | 0.803 | 500.962 | 0.160% | 0.217 | 564.4 |
| 1 × 500 ms | reuse | 0.254 | 500.334 | 0.051% | 0.049 | 142.9 |
| 1 × 500 ms | Trio | 0.386 | 500.469 | 0.077% | 0.049 | 289.5 |

Each cell is a median across 12 fresh processes. Sleep-window CPU sums process CPU
across the intervals spent inside the worker's sleep. Handoff latency starts at
the worker's final timestamp and ends when the awaiting task resumes. It excludes
dispatch and worker creation. The table reports the median of per-process p50s.

| Workload | CPU change from PR18 | Min to max change | Blocks with lower CPU | Elapsed change from PR18 | CPU change from Trio |
|---|---:|---:|---:|---:|---:|
| 100 × sleep(0) | -48.2% | -54.0% to -41.8% | 12/12 | -30.2% | -39.4% |
| 20 × 25 ms | -28.0% | -85.0% to +12.5% | 11/12 | -0.4% | -28.0% |
| 1 × 500 ms | -48.5% | -95.6% to +1414.0% | 9/12 | -0.1% | -35.0% |

Changes are calculated within each three-process block, then summarized across blocks.
The 500 ms case times one call after warm-up, so a fraction of a millisecond of
additional CPU can materially change its relative percentage.

## Reproducing the run

The host was a shared Linux 6.18.64 x86_64 VM on AMD EPYC 9V74, CPython
3.12.16, with all three variants pinned to logical CPU 7. Both Trior variants
used epoll and the same release native extension. Each process completed one
warm-up call before timing. Each of the six possible execution orders occurred
twice per workload. The harness measures steady-state sequential calls;
pool startup and shutdown are outside the timed interval.

Run from each Trior checkout with the same Python interpreter. Choose a
logical CPU available to the process. For Trio, pass `trio` as the runtime.

```sh
export PYTHONPATH="$PWD/python" TRIOR_REACTOR=epoll
taskset -c 7 python benchmarks/bench_to_thread.py trior --calls 100 --delay 0
taskset -c 7 python benchmarks/bench_to_thread.py trior --calls 20 --delay .025
taskset -c 7 python benchmarks/bench_to_thread.py trior --calls 1 --delay .5
```

[Per-process measurements, execution order and handoff latency](benchmarks/worker-reuse-linux.csv)
