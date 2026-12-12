# Worker completion and idle CPU

A synchronous function slept in a worker while the event loop had no other
tasks, timers or I/O to service. A single 500 ms wait took a median 0.24 ms
of process CPU in Trior. Repeated 25 ms waits used about 1% of one core in
both runtimes. On very short calls Trior used more CPU in all eight pairs.

## Worker calls

Each row gives the median of eight fresh processes. Each process made one
warm-up call before timing. A pair ran both runtimes sequentially, alternating
which runtime went first. Process CPU includes all threads. Sleep-window CPU
is process CPU measured between entry to and return from the worker's
`time.sleep`, summed across calls. Occupancy is process CPU / elapsed time
within each sample.

| Work per process | Runtime | Elapsed (ms) | CPU (ms) | One-core occupancy | Sleep-window CPU (ms) | Return latency p50 (µs) |
|---|---|---:|---:|---:|---:|---:|
| 1 × 500 ms | Trio | 500.46 | 0.381 | 0.076% | 0.045 | 280 |
| 1 × 500 ms | Trior | 500.36 | 0.239 | 0.048% | 0.051 | 178 |
| 20 × 25 ms | Trio | 506.81 | 5.333 | 1.052% | 0.663 | 170 |
| 20 × 25 ms | Trior | 507.28 | 5.262 | 1.037% | 1.027 | 113 |
| 100 × sleep(0) | Trio | 10.96 | 5.992 | 55.0% | 1.341 | 25 |
| 100 × sleep(0) | Trior | 12.96 | 7.719 | 59.6% | 2.458 | 23 |

Return latency starts at the worker's final timestamp and ends when the
awaiting task resumes. Its median pools all calls in that row. It excludes
dispatch and thread startup. In the 25 ms case, total process CPU ranges
overlapped (Trio 4.50–9.58 ms, Trior 3.98–12.10 ms). For the 500 ms case,
one Trior sample consumed 4.94 ms CPU, compared with its 0.24 ms median.

With `sleep(0)` the worker yields to the OS. This puts more of the cost on
the dispatch path. Trior used a median 30.3% more CPU within pairs. This
initial implementation created a daemon thread and socket pair per call. See
the [worker reuse comparison](worker-reuse.md) for follow-up measurements.

## Scheduler control

The existing checkpoint benchmark spawned 600 tasks and completed 60,000
checkpoints without calling the thread API. It ran in 12 fresh-process pairs
with alternating order, comparing the Python code from main at `157f2fb`
against this branch using the same native binary. Median CPU was 37.31 ms
on main and 36.61 ms on the branch. Calculating the change within each pair
gives a median **+1.35%** (range −6.60% to +5.03%). The measurements do not
resolve a consistent change at this workload size.

## Reproducing a sample

Measurements used CPython 3.12.16, Trio 0.35.0, Linux 6.18.64 x86_64,
epoll, and one pinned logical CPU on a shared AMD EPYC 9V74 VM. Commands
assume a release build and a virtual environment containing Trio.

```sh
export PYTHONPATH="$PWD/python" TRIOR_REACTOR=epoll
for runtime in trio trior; do
    taskset -c 7 python benchmarks/bench_to_thread.py "$runtime" --calls 1 --delay .5
    taskset -c 7 python benchmarks/bench_to_thread.py "$runtime" --calls 20 --delay .025
    taskset -c 7 python benchmarks/bench_to_thread.py "$runtime" --calls 100 --delay 0
done
taskset -c 7 python benchmarks/bench_runtime.py checkpoint rust
```

Use an available CPU number on the measuring host. For the scheduler control,
run the last command once per checkout in each pair. Socket, timer and file
workloads with other active tasks can have different wake latency and CPU costs.

[Paired measurements and individual return latencies](benchmarks/to-thread-linux.jsonl)
