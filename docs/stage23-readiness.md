# Stage 23 readiness experiment

The Python descriptor wait now checks cancellation using the runtime it has
already retrieved. On successful wakeup, the Rust reactor has already removed
the ready direction and State::deliver_io has cleared the task's io_wait.
Exceptional exits from parking still unregister the waiter.

## Linux results

CPython 3.12.16, x86_64, one pinned CPU, same native release extension for both
versions. Compare main at 157f2fb with the Python change. Alternate revision
order across nine trials, starting a fresh process for each trial. Medians
include socket setup and teardown. Occupancy uses one CPU as 100%.

| 600 socket pairs | Wall ms, before / after | Process CPU ms, before / after | Occupancy %, before / after |
|---|---:|---:|---:|
| Dense epoll | 160.67 / 158.96 | 115.23 / 109.45 | 72.38 / 69.25 |
| Dense poll | 143.97 / 140.37 | 92.95 / 88.30 | 64.40 / 63.20 |
| Sparse epoll | 25.80 / 25.55 | 16.87 / 16.46 | 65.00 / 64.43 |
| Sparse poll | 95.08 / 99.86 | 85.06 / 89.81 | 89.90 / 89.94 |

A separate 21-trial sparse poll comparison again had higher median CPU time
(73.10 to 78.81 ms). The cause remains open. Keep this change experimental
until that result is understood. A separate instrumented dense epoll run
counted 30,000 epoll_ctl ADDs and 30,000 DELs for 30,000 deliveries, using
a preloaded libc call counter. The Python change leaves this kernel traffic
intact. Registration reuse needs its own experiment with fd reuse, close and
cancellation tests.

For each revision run each command with TRIOR_REACTOR=default and poll
and PYTHONPATH pointing to that revision's python directory.

```sh
taskset -c 1 python benchmarks/bench_io.py trior --count 600 --rounds 50 --repeat 1
taskset -c 1 python benchmarks/bench_sparse_io.py trior --count 600 --rounds 3000 --repeat 1
```
