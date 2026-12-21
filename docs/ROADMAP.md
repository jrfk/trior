# Trior development roadmap

Trior 0.3.0 targets a [subset of Trio 0.35.0](api.md#implemented-apis)
on CPython 3.12. Stage numbers identify work areas. Several stages can be
active at once.

## Next steps

1. **External threads (Stage 25).** Follow up on [explicit tokens](api.md#external-threads)
   with nonblocking `TrioToken.run_sync_soon()`, idempotent submissions,
   callback failure handling and shutdown ordering.
   See [external thread measurements](external-threads.md),
   [worker callback measurements](worker-callbacks.md) and
   [worker cancellation benchmark](worker-cancellation.md) as baselines.
2. **Expand cancellation coverage (Stages 24 and 26).** Exercise cancellation
   during nursery startup, simultaneous readiness and cancellation, nested
   exception groups and cleanup. Add deadline helpers with differential tests
   for timeout expiry, shielding and exception propagation.
3. **Extend the resource tests (Stages 23 and 29).** Combine idle and burst
   traffic, descriptor reuse, DNS, abandoned workers and reconnects in a
   sustained 600-task run. Compare default epoll with opt-in one-shot mode
   before considering a default change.

## Stage status

| Stage | Current scope | Remaining work |
|---|---|---|
| 1–17 | Independent Rust scheduler, cancellation and timers. [Research history](research.md) | Broader behavioral coverage in Stage 24 |
| 18 | Events, locks, semaphores and memory channels | Additional synchronization primitives and statistics |
| 19–20 | Unix socket subset, Linux epoll, macOS kqueue and comparison poll backend | [Socket API gaps](api.md#planned-apis) |
| 20.5 | Active package separated from archived research | Complete |
| 20.6 | [Nursery startup handshake](../tests/test_nursery_start.py) and task status | Task names and startup into a non-ancestor nursery |
| 21 | Numeric TCP connections, streams and listeners. [Loopback measurements](stage21-results.md) | Higher-level serving helpers |
| 22 | Async forward and reverse DNS, hostname clients and listeners, Happy Eyeballs | Custom resolvers |
| 23 | [Readiness overhead reduced](stage23-readiness.md). Linux registration reuse available via `TRIOR_REACTOR=epoll-oneshot` | Long-duration descriptor churn and idle CPU checks |
| 24 | [Cancellation and deadline tests](../tests/test_runtime.py) cover selected cases | Timeout helpers, exception groups and resource cleanup |
| 25 | [Worker calls](api.md#calling-a-blocking-function), [capacity limiting](../tests/test_capacity.py), [worker reuse](worker-reuse.md), sync/async worker callbacks and [cooperative cancellation](api.md#checking-for-cancellation-in-a-worker), [external thread callbacks](api.md#external-threads) | Nonblocking token submissions |
| 26 | [API inventory](api.md) and selected differential tests against Trio 0.35.0 | Map remaining gaps to upstream test cases and adapt relevant tests |
| 27 | AnyIO investigation pending | Identify backend requirements and test supported scenarios |
| 28 | TCP loopback benchmarks available | Benchmark complete HTTP applications |
| 29 | [Fixed-rate workload](steady-state-results.md), mixed TCP and [worker churn](worker-churn.md) measured separately | Sustained mixed workload with idle and burst phases |
| 30 | [Package metadata](../pyproject.toml) targets CPython 3.12 | Build and test newer CPython versions and free-threaded builds |
| 31 | [CI](../.github/workflows/ci.yml) covers Linux x86_64 and macOS ARM64, native and poll | Verify additional platforms before expanding support |
| 32 | Cargo supplies the version. CI builds and verifies wheels and the source distribution | Follow the [release guide](release.md) for each release |

## Follow-up details

### I/O and scheduler measurements

Linux uses epoll by default. The [kernel probe](stage23-epoll-rearm.md)
isolates registration costs. The [runtime benchmark](../benchmarks/bench_rearm.py)
compares dense, sparse and idle workloads. In the [mixed TCP experiment](https://github.com/jrfk/trior/pull/16),
600 loopback clients completed 12,000 exchanges per two-second trial. Median
paired CPU time fell 2.97% with one-shot mode. Longer runs should track stale
events, descriptor counts, resident memory and p99 latency.

The [task benchmark](../benchmarks/bench_task_loop.py) measures already-started
tasks without sockets. Compare checkpoint throughput, timer lateness and CPU
occupancy separately. The [work distribution experiment](https://github.com/jrfk/trior/pull/17)
shows how concentrating CPU work in a few tasks can delay other tasks.

### Worker lifetime

The [mixed cancellation probe](../benchmarks/bench_worker_churn.py) checks
both a single long-lived run and repeated shutdown with blocked workers.
All 12 Linux trials returned to their baseline thread and descriptor counts.
The probe uses a local resolver stub. Real resolver latency and long-duration
memory growth remain open. Record completed work, CPU time, elapsed time,
cancellation latency and resource counts when extending these experiments.
