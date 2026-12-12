# Mixed DNS and worker cancellation

This Linux probe runs four local lookups through the asynchronous resolver and
four blocking calls through `to_thread.run_sync` in each batch. It waits for all
eight workers to start, cancels two of each kind and checks the four remaining
results. The resolver is patched to exercise the worker path deterministically
and resolves only a numeric loopback address. This isolates worker lifetimes
from external DNS availability.

In warm mode, one run processes all batches and drains completion sockets after
each batch. In fresh mode, each run exits with four abandoned workers still
blocked. The harness then releases those workers and waits for thread and file
descriptor counts to return to baseline.

## Results

On Linux x86_64 with CPython 3.12.16 and the integrated DNS implementation from
#9, three processes per mode and backend ran 1,000 batches each. All 12 trials
returned to one thread and four file descriptors. The warm runs held eight idle
workers between batches, with five descriptors on epoll and four on poll.
Across 96,000 calls including 48,000 cancellations, the median resident memory
in the final 100 settled samples exceeded the first 100 by 12–32 KiB per trial.
Process RSS at exit from the measured loop was about 0.8 MiB above the cold
baseline. These short repeated trials cover cleanup under churn. They leave
long-duration memory growth and real DNS latency open.

[Trial measurements](benchmarks/mixed-worker-churn-linux.csv)

## Reproduction

Use a release build on Linux with /proc mounted. Run each command in a new
process three times per backend. The script emits JSON lines. The CSV records
the ranges of the busy and settled samples and the first and last 100 settled
RSS medians. CPU and elapsed times include the harness and /proc sampling.

```sh
for backend in epoll poll; do
    for mode in warm fresh; do
        TRIOR_REACTOR="$backend" python benchmarks/bench_worker_churn.py "$mode" --batches 1000
    done
done
```
