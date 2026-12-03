# TCP loopback results for the 0.2.0 candidate

Measured at commit `f54cbd9` on Linux x86_64, CPython 3.12.16, AMD EPYC 9V74, pinned to CPU 0. The candidate used epoll and an existing native extension with unchanged Rust sources. The baseline was Trio 0.35.0. Both ends ran in one process. These short loopback trials measure the candidate on this host; macOS, installed release wheels and sustained production load were outside this run.

Five fresh processes per runtime and connection count, alternating runtime order between repeats. Each process opened connections sequentially, warmed up each connection with one echo, then ran the sparse and dense phases. Payloads were 64 bytes each way and every echo was checked. Setup latency spans connect through accept. Sparse traffic used one connection for 200 requests scheduled 5 ms apart; latency includes lateness relative to the scheduled send time. Dense traffic used one outstanding request per connection with no pacing. Throughput and CPU use include both endpoints. CPU occupancy is process CPU time divided by elapsed time, with one core equal to 100%.

Each cell is the median of the five trial summaries. Percentiles are calculated within each trial before taking the median.

| Connections | Runtime | Phase | Ops | Wall ms | CPU ms | CPU % | CPU µs/op | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | trio | setup | 1 | 0.52 | 0.51 | 99.34 | 512.772 | 1936.0 | 0.500 | 0.500 | 0.500 |
| 1 | trior | setup | 1 | 0.40 | 0.39 | 99.20 | 392.684 | 2496.8 | 0.389 | 0.389 | 0.389 |
| 1 | trio | sparse | 200 | 1000.76 | 32.22 | 3.22 | 161.099 | 199.8 | 0.721 | 1.156 | 1.214 |
| 1 | trior | sparse | 200 | 1000.68 | 20.52 | 2.05 | 102.575 | 199.9 | 0.654 | 1.123 | 1.181 |
| 1 | trio | dense | 1200 | 34.64 | 34.64 | 100.00 | 28.869 | 34640.6 | 0.026 | 0.040 | 0.086 |
| 1 | trior | dense | 1200 | 26.19 | 25.94 | 99.82 | 21.618 | 45818.5 | 0.019 | 0.031 | 0.079 |
| 64 | trio | setup | 64 | 13.09 | 13.08 | 99.98 | 204.410 | 4891.1 | 0.172 | 0.379 | 0.646 |
| 64 | trior | setup | 64 | 3.95 | 3.95 | 99.94 | 61.711 | 16197.7 | 0.038 | 0.132 | 0.418 |
| 64 | trio | sparse | 200 | 1000.66 | 32.79 | 3.28 | 163.943 | 199.9 | 0.708 | 1.158 | 1.225 |
| 64 | trior | sparse | 200 | 1000.86 | 18.70 | 1.87 | 93.518 | 199.8 | 0.642 | 1.115 | 1.149 |
| 64 | trio | dense | 1152 | 34.97 | 34.97 | 100.00 | 30.356 | 32940.6 | 1.848 | 2.511 | 2.791 |
| 64 | trior | dense | 1152 | 27.42 | 27.35 | 99.93 | 23.741 | 42011.9 | 1.394 | 2.223 | 2.258 |
| 600 | trio | setup | 600 | 111.53 | 111.41 | 99.99 | 185.678 | 5379.5 | 0.148 | 0.329 | 0.502 |
| 600 | trior | setup | 600 | 30.42 | 30.42 | 99.92 | 50.696 | 19724.7 | 0.033 | 0.126 | 0.222 |
| 600 | trio | sparse | 200 | 1000.83 | 32.76 | 3.27 | 163.808 | 199.8 | 0.692 | 1.165 | 1.220 |
| 600 | trior | sparse | 200 | 1000.38 | 20.32 | 2.03 | 101.605 | 199.9 | 0.675 | 1.116 | 1.194 |
| 600 | trio | dense | 7200 | 294.07 | 293.96 | 100.00 | 40.828 | 24484.2 | 22.265 | 34.224 | 38.792 |
| 600 | trior | dense | 7200 | 190.92 | 190.47 | 99.75 | 26.454 | 37713.0 | 15.245 | 18.441 | 19.034 |

## Reproduce on Linux

Use the release-mode development build and pinned test dependencies described in the [README](../README.md#development). Activate the environment. Choose an available CPU and allow at least 2,048 open file descriptors for the 600-connection case.

```sh
for repeat in 1 2 3 4 5; do
  for n in 1 64 600; do
    order="trio trior"
    if [ $((repeat % 2)) -eq 0 ]; then order="trior trio"; fi
    for runtime in $order; do
      TRIOR_REACTOR=default taskset -c 0 python benchmarks/bench_tcp_streams.py "$runtime" "$n" || exit 1
    done
  done
done > tcp-trials.jsonl
```

[Original trial summaries in execution order](benchmarks/tcp-0.2.0-linux.jsonl)
