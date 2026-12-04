#!/usr/bin/env bash
# Run a scenario for every system, one after the other (skipping runs that have results).
#
#   scripts/run-all.sh [scenario] [systems...]
#
# Scenarios:
#   replay-1x       the market as it was: 3 + 15 minutes per system (~20 minutes)
#   saturate        as fast as each system takes the messages: RUNS (3) runs of 1 + 5 minutes
#   saturate-dedup  the same with every message published by two feed handlers, deduplicated
#                   by the system (NATS JetStream, Fibre)
# Results go to results/<scenario>/<system>[-r<n>].json; then the tables and charts are made.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scenario=${1:-replay-1x}; shift || true
systems=("$@")
runs=1
case $scenario in
  replay-1x) args=(-scale 1); default=(null fibre kafka redpanda nats pulsar rabbitmq iggy valkey questdb) ;;
  saturate|saturate-dedup)
    # The client gets 2 cores so that it is not the limit, the system the other 2. 8 publishers
    # and up to SAT_IN_FLIGHT messages unacknowledged, so that no client-side pipeline caps a
    # system. Fibre runs its multi-threaded runtime (its setting for peak throughput); the
    # replays its default, single-threaded one.
    export BROKER_CPUS=0-1 BENCH_CPUS=2-3
    export FIBRE_RUNTIME=multi-thread
    args=(-saturate -warmup 1 -minutes "${SAT_MINUTES:-5}" -drain 60s -shards 8 -in-flight "${SAT_IN_FLIGHT:-200000}")
    runs=${RUNS:-3}
    default=(null fibre kafka redpanda nats pulsar rabbitmq iggy valkey questdb)
    if [ "$scenario" = saturate-dedup ]; then
      args+=(-dup-feeds 2); default=(fibre nats)
      export FIBRE_CONFIG=./cluster-dedup.json
    fi ;;
  *) echo "unknown scenario $scenario" >&2; exit 1 ;;
esac
[ ${#systems[@]} -gt 0 ] || systems=("${default[@]}")
mkdir -p "$root/results/$scenario"
for s in "${systems[@]}"; do
  n=$runs
  case $s in null) n=1 ;; esac  # the harness's own ceiling: one run
  for i in $(seq 1 "$n"); do
    label="$scenario/$s"; [ "$runs" -gt 1 ] && label="$scenario/$s-r$i"
    # Resume only results from the normalized batching policy, at the same settings.
    # Old results omit defaults and used different adapter batching; rerun them.
    if [ -f "$root/results/$label.json" ] && [ -z "${FORCE:-}" ] && \
      python3 "$root/scripts/check-batching.py" "$root/results/$label.json" "${BATCH_LINGER:-1ms}" "${BATCH_BYTES:-65536}"; then
      echo "== have results/$label.json" >&2; continue
    fi
    LABEL="$label" "$root/scripts/run.sh" "$s" "${args[@]}" || echo "== $label failed" >&2
  done
done
"$root/scripts/update-readme.sh" "$scenario"
