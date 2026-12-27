# Benchmarks

`echo_bench` is a ping-pong load generator: each connection keeps exactly one
request in flight and records the round-trip time of every reply. Latency is
measured on the client with `steady_clock` around `send() -> recv()`, so it
includes client overhead, loopback/kernel networking, the server's epoll
dispatch, echo callback and write path.

## Build & run

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
./benchmarks/run_benchmarks.sh
```

The script starts `echo_server` with `REACTOR_EPOLL_MODE=lt` and `=et`, runs
`echo_bench` for increasing connection counts, and writes a Markdown table to
`benchmarks/results/<timestamp>.md` (raw outputs are saved next to it).

Single run by hand:

```bash
./build/echo_server 8888 4 &
REACTOR_EPOLL_MODE=et ./build/echo_server 8888 4 &
./build/echo_bench --port 8888 --conns 256 --threads 2 --size 64 --seconds 5
```

## What is measured

| column | meaning |
|---|---|
| `conns` | concurrent in-flight connections (total across benchmark threads) |
| `req/s` | completed request/response pairs per second |
| `MiB/s` | payload throughput (`req/s * message size`) |
| `avg us` | mean round-trip latency in microseconds |
| `p50 / p99 / p99.9 us` | tail latencies (samples capped at 2,000,000 per thread) |

## Notes

- Latency and throughput depend heavily on CPU, kernel, whether the process is
  pinned to a core, and the `net.core.somaxconn` backlog. Always include the
  machine info from the report header when comparing numbers.
- `echo_server` uses one accept loop + a pool of IO loops; the benchmark's
  client threads compete with the server for CPU when both run on one machine,
  so absolute numbers are a lower bound for a two-machine setup.
- A reference run on Ubuntu 26.04 / g++ 15 is recorded in
  [`RESULTS.md`](RESULTS.md) (56,487 req/s at 256 connections, epoll LT). Keep
  your own `benchmarks/results/*.md` alongside it when comparing machines.
