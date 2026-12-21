# Worker callbacks

A worker owns one end of its job socket. A byte requests synchronous work
on the loop and a reply byte acknowledges completion. EOF still signals job
completion or shutdown. The worker waits for only one callback at a time.
The loop waits on reactor readiness. No polling timer is needed.

## Runtime lifetime

In [the first run](https://github.com/jrfk/trior/actions/runs/50595594535),
pytest reported unraisable PyO3 errors on macOS poll and Linux one-shot epoll.
Python can collect a traceback cycle on a worker, including the last reference
to a runtime that PyO3 previously required to be destroyed on its owner thread.
The regression test deliberately releases that reference on a worker.

The native runtime now checks the owner thread for access, but can be dropped
on another thread. A nonblocking mutex protects scheduler state and is
released before resuming a coroutine. An [initial implementation](https://github.com/jrfk/trior/actions/runs/50595844926)
increased median CPU time for 120,000 checkpoints from 52.29 to 57.83 ms.
The revised dispatch path reuses one guard for task selection and preparation
and looks up the selected task once.

## Synchronous measurements

[CI samples](https://github.com/jrfk/trior/actions/runs/50596070480)
on hosted runners, CPython 3.12, default reactor. Run each of the following
in a fresh process three times per platform.

```sh
python benchmarks/bench_from_thread.py trio
python benchmarks/bench_from_thread.py trior
```

Each worker warms up once, sleeps for 250 ms, then makes 1,000 synchronous
callbacks. Values are medians of three per-process measurements. Idle CPU
is process CPU time during the sleep. Actual wall time varies, especially
on macOS. These short samples cannot establish an idle CPU improvement.

| Platform | Runtime | Idle CPU (ms) | Round trip p50 (µs) | p99 (µs) |
|---|---|---:|---:|---:|
| macOS | Trio | 0.036 | 52.17 | 244.96 |
| macOS | Trior | 0.032 | 19.75 | 109.21 |
| Linux | Trio | 0.031 | 50.48 | 72.61 |
| Linux | Trior | 0.056 | 36.08 | 60.03 |

Linux Trior p50 ranged from 13.49 to 36.31 µs. Measure on dedicated
hardware with longer idle periods before drawing deployment conclusions.

For the Linux scheduler check, build release extensions using the PR and
base versions of `src/runtime.rs` with the same Python facade. Alternate
base, PR, PR, base five times in fresh processes on the same runner with
`python benchmarks/bench_task_loop.py trior checkpoint`. With 600 tasks
and 200 checkpoints each, median process CPU time was 47.20 ms for base
(range 45.83–48.11) and 46.81 ms for the revision (45.98–47.70).
The ranges overlap. Compare within each run as the runners differ.

## Asynchronous callbacks

[CI samples](https://github.com/jrfk/trior/actions/runs/50596975776) for
`from_thread.run()` use a single worker and an async echo function that
yields once per call. Each fresh process warms up, sleeps for 250 ms, then
checks 3,000 results. Run on a release build using the default reactor.

```sh
for trial in 1 2 3 4; do
    for api in trio trior trior trio; do
        python benchmarks/bench_from_thread.py "$api" --async
    done
done
```

Medians across eight processes per runtime. Active CPU covers all 3,000
calls, including worker and loop CPU. Idle CPU covers only the sleep.
Latency columns show medians of per-process percentiles.

| OS | Runtime | Active CPU (ms) | Idle CPU (ms) | p50 (µs) | p99 (µs) |
|---|---|---:|---:|---:|---:|
| macOS | Trio | 264.09 | 0.029 | 139.62 | 539.92 |
| macOS | Trior | 77.67 | 0.024 | 21.96 | 64.98 |
| Linux | Trio | 168.46 | 0.044 | 50.29 | 79.41 |
| Linux | Trior | 126.43 | 0.040 | 33.38 | 58.08 |

Linux active CPU ranged from 156.71 to 201.79 ms for Trio and 106.98 to
145.17 ms for Trior. On macOS the ranges were 184.00–363.06 and
62.04–102.75 ms respectively. A [shorter run](https://github.com/jrfk/trior/actions/runs/50596800563)
with three processes per runtime, fixed order and 1,000 calls each gave
the opposite Linux p50 ordering (Trio 40.40 µs, Trior 47.82 µs).
Idle CPU differences are small and the ranges overlap. These hosted-runner
measurements do not predict performance on robot hardware.


## Host task compatibility check

[Measurement run](https://github.com/jrfk/trior/actions/runs/50733123395)
at `5018efd` after the callback ownership and cancellation fixes. This
measures a default worker calling back without an explicit token.
See [external threads](external-threads.md) for the separate token path.

Release builds on hosted Linux (epoll) and macOS (kqueue) runners, CPython
3.12 and Trio 0.35.0, default affinity. One warmup, a 250 ms idle period,
then 1,000 synchronous callbacks or 3,000 async callbacks with a checkpoint.
Run each sample in a fresh process:

```sh
for mode in '' '--async'; do
  for api in trio trior trior trio trio trior; do
    python benchmarks/bench_from_thread.py "$api" $mode
  done
done
```

Medians by column. Times in milliseconds except round-trip p50 and p99
in microseconds. The final column lists active process CPU samples.

| OS | Call | Runtime | Wall | CPU | p50 | p99 | Idle wall | Idle CPU | CPU samples |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| Linux | run_sync | trio | 72.069 | 65.704 | 64.9 | 109.55 | 250.109 | 0.045 | 81.585, 65.047, 65.704 |
| Linux | run_sync | trior | 42.33 | 39.276 | 39.03 | 72.56 | 250.104 | 0.037 | 39.276, 38.641, 45.146 |
| Linux | run | trio | 237.399 | 233.307 | 75.1 | 116.24 | 250.135 | 0.053 | 233.307, 242.394, 220.202 |
| Linux | run | trior | 129.723 | 120.062 | 41.11 | 69.56 | 250.116 | 0.051 | 120.062, 144.601, 113.003 |
| macOS | run_sync | trio | 79.517 | 44.126 | 52.38 | 261.42 | 258.593 | 0.043 | 42.809, 44.126, 54.043 |
| macOS | run_sync | trior | 25.939 | 22.903 | 20.62 | 62.12 | 290.754 | 0.031 | 22.903, 12.911, 26.248 |
| macOS | run | trio | 534.539 | 289.353 | 134.58 | 472.29 | 321.823 | 0.043 | 289.353, 301.292, 266.163 |
| macOS | run | trior | 79.337 | 80.95 | 20.75 | 103.71 | 323.662 | 0.049 | 75.296, 80.95, 108.529 |

Three samples per combination are preliminary. Compare runtimes within
this run only. Runner variability prevents estimating the cost of the
fixes from historical measurements. Short idle windows do not establish
sustained CPU utilization on a robot.
