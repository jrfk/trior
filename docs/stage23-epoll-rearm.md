# Linux epoll rearming experiment

The current Linux reactor removes an interest once its last waiter is ready.
This isolated probe compares ADD followed by DEL with EPOLLONESHOT followed
by MOD on the next wait. Each round installs the same interests, sends one
byte per active socket pair, waits in batches of up to 256, validates the
per-round token, and reads every byte. The timer includes the first interest
registrations, all delivery work, and the final per-event DELs for the
baseline. Socket creation and final teardown are outside the timer.

Linux x86_64 6.18.64, GCC 14.2.0, CPU 1. Each workload used 24 pairs of fresh
processes, evenly split between baseline-first and candidate-first in shuffled
order. Both cases used 600 socket pairs and delivered 30,000 bytes. Dense
activated every pair for 50 rounds. Sparse kept 599 pairs idle for 30,000 rounds.

| Workload | ADD/DEL CPU / wall ms | One-shot CPU / wall ms | Median paired CPU change |
|---|---:|---:|---:|
| Dense | 34.32 / 34.88 | 23.12 / 23.14 | -33.6% |
| Sparse | 44.59 / 45.12 | 33.22 / 33.72 | -25.3% |

Dense epoll_ctl calls fell from 60,000 to 30,000 (600 ADD, 29,400 MOD).
Sparse calls fell from 60,599 to 30,599 (600 ADD, 29,999 MOD). These figures
cover kernel I/O and the C driver. Trior scheduling, cancellation, token-map
lookups and Python coroutine execution are outside this experiment.

## Descriptor reuse and integration

Each process first keeps an alias to an old socket, queues readiness on it,
and replaces its descriptor number with a different socket using dup2.
MOD for the replacement returns ENOENT, and ADD succeeds. The pending
notification for the old socket still carries the retired token. The new
token appears only after writing to the new peer. A runtime must discard
retired tokens before dispatch and retry MOD as ADD on ENOENT.

The next Rust prototype should limit retained registrations, rearm any
remaining opposite-direction waiter after a one-shot notification, and
explicitly remove active interests on close or cancellation. Verify fd churn,
alias lifetime, stale queued events, independent readers/writers and idle CPU
before comparing Trior end to end. This probe uses one read waiter per socket.

## Reproduction

```sh
cc -O2 -Wall -Wextra -Werror benchmarks/bench_epoll_rearm.c -o /tmp/bench_epoll_rearm
taskset -c 1 /tmp/bench_epoll_rearm add-del dense
taskset -c 1 /tmp/bench_epoll_rearm oneshot dense
taskset -c 1 /tmp/bench_epoll_rearm add-del sparse
taskset -c 1 /tmp/bench_epoll_rearm oneshot sparse
```

Each result reports process CPU seconds, elapsed seconds, and ADD, MOD, DEL
counts in that order.
