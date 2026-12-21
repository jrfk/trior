# External thread callbacks

A run allocates a nonblocking socket pair and one private watcher on first
token access. Under a lock, callers signal the empty-to-nonempty transition
and append requests. The watcher detaches a batch and releases the lock
before calling Python. It dispatches async work as separate children so a
waiting callback can be unblocked by another caller. Closing the queue
rejects new submissions and completes outstanding queued futures with
`RunFinishedError`. A running callback can still delay shutdown if it blocks
or shields cancellation indefinitely.

## Preliminary measurements

[CI run 50708345238](https://github.com/jrfk/trior/actions/runs/50708345238),
commit `22feda2`, release build, Trio 0.35.0, default runner affinity.
Ubuntu 26.04.1 with CPython 3.12.16 and epoll, macOS 26.7.3 arm64 with
CPython 3.12.10 and kqueue. Run from an activated development environment:

```sh
for mode in '' '--async'; do
  for api in trio trior trior trio trio trior; do
    python benchmarks/bench_from_thread.py "$api" --external $mode
  done
done
```

One external executor thread waits for each result. After one warmup and
a 250 ms sleep, measure 1,000 sync calls to int or 3,000 async calls with
one checkpoint each. Each row gives independent column medians over three
fresh processes, followed by all active CPU samples in execution order.
Wall and CPU times are in ms, round-trip percentiles in microseconds.

| OS | Call | Runtime | Wall | CPU | p50 | p99 | Idle wall | Idle CPU | CPU samples |
|---|---|---|---:|---:|---:|---:|---:|---:|---|
| Linux | run_sync | trio | 46.338 | 46.291 | 44.05 | 68.65 | 250.125 | 0.107 | 46.444, 46.291, 46.18 |
| Linux | run_sync | trior | 25.851 | 26.269 | 14.38 | 53.94 | 250.127 | 0.045 | 26.269, 30.643, 17.912 |
| Linux | run | trio | 151.595 | 153.935 | 57.61 | 81.23 | 250.12 | 0.048 | 145.439, 179.649, 153.935 |
| Linux | run | trior | 97.203 | 95.974 | 41.71 | 58.55 | 250.115 | 0.042 | 95.974, 83.945, 123.635 |
| macOS | run_sync | trio | 53.883 | 56.617 | 32.56 | 184.12 | 299.205 | 0.07 | 56.617, 47.079, 65.663 |
| macOS | run_sync | trior | 25.573 | 25.961 | 19.42 | 111.5 | 288.155 | 0.03 | 31.082, 24.425, 25.961 |
| macOS | run | trio | 365.401 | 240.701 | 93.88 | 329.46 | 297.216 | 0.027 | 302.134, 191.907, 240.701 |
| macOS | run | trior | 82.099 | 82.646 | 21.21 | 118.75 | 268.298 | 0.045 | 79.525, 82.646, 93.587 |

Active CPU time fell in these trials. Short idle windows were noisy and
macOS async idle CPU was higher for Trior. These results do not establish
lower sustained CPU utilization, performance under contention, or savings
for a robot workload. Repeat on target hardware with fixed-rate traffic.
