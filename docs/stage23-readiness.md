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

## Isolating the two changes

We tested the baseline, just the cancellation-check change, just the unregister
change, and both. All variants used identical release-extension bytes, CPython
3.12.16 and CPU 1. Each block contained all four variants. We randomized the
starting order and rotated it so each variant occupied each position equally
often. The following are median process CPU milliseconds from fresh processes.
The sparse poll case used 32 blocks, and the other cases used 16 each.

| Workload | Baseline | Check only | Unregister only | Both |
|---|---:|---:|---:|---:|
| Sparse poll | 83.53 | 78.74 | 80.58 | 84.61 |
| Dense poll | 94.48 | 90.21 | 90.76 | 87.51 |
| Sparse epoll | 18.46 | 18.15 | 18.23 | 17.76 |
| Dense epoll | 120.13 | 116.08 | 117.80 | 113.18 |

Sparse poll baseline CPU alone ranged from 56.46 to 113.36 ms. To control for
socket setup and per-runtime differences we also ran all four wait functions
inside each of 40 fresh poll processes. In each process 599 readers stayed
parked and the same remaining socket pair completed all four trials. For each
variant we warmed up for 100 deliveries and timed the next 3,000. Position was
balanced across processes. We measured only delivery in this control.

| Sparse poll variant | Median paired CPU change from baseline | Approx. 95% bootstrap interval |
|---|---:|---:|
| Check only | -0.59% | -1.77% to +0.61% |
| Unregister only | -0.27% | -1.05% to +1.40% |
| Both | -0.59% | -2.09% to +1.14% |

Each process contributed one percentage difference per comparison; intervals
use 3,000 resamples of the 40 paired observations. Neither individual change
reproduced the earlier 5–8% penalty in steady-state delivery. This does not
explain all variation in the full startup-to-teardown measurement. Keep both
changes together for review: the combined variant had the lowest median CPU
on both dense workloads. These measurements cover Linux only.
