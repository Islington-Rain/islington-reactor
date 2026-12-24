#!/usr/bin/env bash
# Runs echo_bench against echo_server for several concurrency settings and
# writes a Markdown report under benchmarks/results/.
#
# Usage:
#   cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
#   cmake --build build -j
#   ./benchmarks/run_benchmarks.sh
#
# Environment overrides:
#   PORT=8888 IO_THREADS=4 DURATION=3 SIZE=64 CONNS_LIST="1 16 64 256" MODES="lt et"

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-$ROOT_DIR/build}"
SERVER="$BUILD_DIR/echo_server"
BENCH="$BUILD_DIR/echo_bench"

PORT="${PORT:-8888}"
IO_THREADS="${IO_THREADS:-4}"
DURATION="${DURATION:-3}"
SIZE="${SIZE:-64}"
CONNS_LIST="${CONNS_LIST:-1 16 64 256}"
MODES="${MODES:-lt et}"
BENCH_THREADS="${BENCH_THREADS:-2}"

if [[ ! -x "$SERVER" || ! -x "$BENCH" ]]; then
  echo "echo_server / echo_bench not found in $BUILD_DIR" >&2
  echo "Build first:  cmake -S \"$ROOT_DIR\" -B \"$BUILD_DIR\" -DCMAKE_BUILD_TYPE=Release && cmake --build \"$BUILD_DIR\" -j" >&2
  exit 1
fi

OUT_DIR="$SCRIPT_DIR/results"
mkdir -p "$OUT_DIR"
OUT_FILE="$OUT_DIR/$(date +%Y%m%d-%H%M%S).md"
SERVER_LOG="$OUT_DIR/server.log"
SERVER_PID=""

cleanup() {
  if [[ -n "$SERVER_PID" ]] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

wait_for_port() {
  for _ in $(seq 1 100); do
    if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then
      exec 3>&-
      return 0
    fi
    sleep 0.05
  done
  return 1
}

{
  echo "# echo_server benchmark report"
  echo
  echo "- date: $(date -Iseconds 2>/dev/null || date)"
  echo "- kernel: $(uname -srm)"
  echo "- cpu: $(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | sed 's/^ *//' || echo unknown)"
  echo "- echo_server: io_threads=$IO_THREADS, poller=$([[ "$MODES" == *et* ]] && echo 'epoll LT/ET' || echo 'epoll LT')"
  echo "- echo_bench: threads=$BENCH_THREADS, size=${SIZE}B, duration=${DURATION}s"
  echo
} >"$OUT_FILE"

for mode in $MODES; do
  echo "## epoll mode: $mode" >>"$OUT_FILE"
  echo >>"$OUT_FILE"

  REACTOR_EPOLL_MODE="$mode" "$SERVER" "$PORT" "$IO_THREADS" >"$SERVER_LOG" 2>&1 &
  SERVER_PID=$!
  if ! wait_for_port; then
    echo "server failed to listen on port $PORT, see $SERVER_LOG" >&2
    cat "$SERVER_LOG" >&2
    exit 1
  fi

  echo "| conns | req/s | MiB/s | avg us | p50 us | p99 us | p99.9 us |" >>"$OUT_FILE"
  echo "|------:|------:|------:|-------:|-------:|-------:|---------:|" >>"$OUT_FILE"

  for conns in $CONNS_LIST; do
    out="$("$BENCH" --port "$PORT" --conns "$conns" --threads "$BENCH_THREADS" \
                     --size "$SIZE" --seconds "$DURATION")"
    echo "$out" >"$OUT_DIR/bench-${mode}-c${conns}.txt"
    reqs_line="$(printf '%s\n' "$out" | grep '^requests=' || true)"
    lat_line="$(printf '%s\n' "$out" | grep '^latency' || true)"
    qps="$(printf '%s\n' "$reqs_line" | awk '{for(i=1;i<=NF;i++) if($i=="throughput=") print $(i+1)}')"
    if [[ -z "$qps" ]]; then
      qps="$(printf '%s\n' "$reqs_line" | sed -n 's/.*throughput=\([0-9.]*\).*/\1/p')"
    fi
    mib="$(printf '%s\n' "$reqs_line" | sed -n 's/.* \([0-9.]*\) MiB\/s.*/\1/p')"
    avg="$(printf '%s\n' "$lat_line" | sed -n 's/.*avg=\([0-9.]*\).*/\1/p')"
    p50="$(printf '%s\n' "$lat_line" | sed -n 's/.*p50=\([0-9.]*\).*/\1/p')"
    p99="$(printf '%s\n' "$lat_line" | sed -n 's/.*p99=\([0-9.]*\).*/\1/p')"
    p999="$(printf '%s\n' "$lat_line" | sed -n 's/.*p99\.9=\([0-9.]*\).*/\1/p')"
    echo "| $conns | ${qps:-n/a} | ${mib:-n/a} | ${avg:-n/a} | ${p50:-n/a} | ${p99:-n/a} | ${p999:-n/a} |" >>"$OUT_FILE"
    echo "[$mode] conns=$conns -> $reqs_line"
  done
  echo >>"$OUT_FILE"

  kill "$SERVER_PID" 2>/dev/null || true
  wait "$SERVER_PID" 2>/dev/null || true
  SERVER_PID=""
done

echo "Report written to: $OUT_FILE"
