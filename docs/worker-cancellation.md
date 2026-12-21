# Cooperative cancellation in a worker

`from_thread.check_cancelled()` reads a per-job scope ID. The loop resolves
the original caller's scopes outside the private worker wait shield, including
changes to the scope stack at nursery startup. Only the loop writes to the
atomic. The ID is the entire message, so no other data depends on its ordering.
The worker binds this snapshot to its native thread for the duration of the
job and clears it in a finally block. No callback or wakeup is required.

[Tests against Trio 0.35](../tests/test_worker_cancel.py) cover deadlines,
unrelated tasks, worker reuse, abandonment and shutdown. In particular, a
shield initially hides an outer cancellation. Removing the shield delivers
it to the job. Re-enabling the shield does not revoke that notification.

## Cost of checking

On a release build with the default reactor, alternate fresh processes and
use a single worker per process.

```sh
for trial in 1 2 3; do
    for api in trio trior trior trio; do
        python benchmarks/bench_worker_check.py "$api"
    done
done
```

The worker warms up once and then checks 500,000 times without cancellation.
Each row reports six process samples in milliseconds. This isolates the
cost of checking. It does not measure worker startup, cancellation latency,
idle CPU usage or an application workload.

An [earlier implementation](https://github.com/jrfk/trior/actions/runs/50601250558)
looked up the Python bridge on every call. It used 113.39 ms median process
CPU on Linux versus 52.17 ms for Trio, and 98.62 ms on macOS versus 42.22 ms
for Trio. [Binding once per job](https://github.com/jrfk/trior/actions/runs/50601449856)
but retaining the Python wrapper still took 56.24 ms versus 36.70 ms for Trio
on Linux and 49.99 ms versus 37.76 ms on macOS. The [native check](https://github.com/jrfk/trior/actions/runs/50601623572)
below only constructs a Python exception when cancellation is pending. Compare runtimes within a runner as hardware
and scheduling vary between runs.

| Platform | Runtime | Median CPU | CPU range | Median wall |
|---|---|---:|---:|---:|
| Linux x86_64, CPython 3.12.16 | Trio 0.35 | 31.53 | 30.74–35.13 | 31.54 |
| Linux x86_64, CPython 3.12.16 | Trior | 14.24 | 14.11–14.28 | 14.25 |
| macOS ARM64, CPython 3.12.10 | Trio 0.35 | 39.17 | 36.35–50.54 | 39.44 |
| macOS ARM64, CPython 3.12.10 | Trior | 16.01 | 14.63–19.75 | 16.53 |
