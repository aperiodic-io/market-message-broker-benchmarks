#!/usr/bin/env bash
# Run a scenario for every system, one after the other (skipping runs that have results).
#
#   scripts/run-all.sh [scenario] [systems...]
#
# Scenarios:
#   replay-1x       the market as it was: 3 + 15 minutes per system (~20 minutes)
#   saturate        as fast as each system takes the messages: RUNS (3) runs of 1 + 5 minutes
#   saturate-dedup  the same with every message published by two feed handlers, deduplicated
#                   by the system (NATS JetStream, Leader0)
# Results go to results/<scenario>/<system>[-r<n>].json; then the tables and charts are made.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scenario=${1:-replay-1x}; shift || true
systems=("$@")
runs=1
failed=0
execution_failed=0
case $scenario in
  replay-1x) args=(-scale 1); default=(null leader0 kafka redpanda nats pulsar rabbitmq iggy valkey questdb) ;;
  saturate|saturate-dedup)
    # Keep the caller's CPU allocation across scenarios; the small defaults
    # preserve the legacy stress-test setup when no allocation is supplied.
    # Eight publishers and up to SAT_IN_FLIGHT unacknowledged messages exercise
    # throughput, but this closed-loop test is not a market-data latency SLA.
    export BROKER_CPUS=${BROKER_CPUS:-0-1} BENCH_CPUS=${BENCH_CPUS:-2-3}
    args=(-saturate -warmup 1 -minutes "${SAT_MINUTES:-5}" -drain 60s -shards 8 -in-flight "${SAT_IN_FLIGHT:-200000}")
    runs=${RUNS:-3}
    default=(null leader0 kafka redpanda nats pulsar rabbitmq iggy valkey questdb)
    if [ "$scenario" = saturate-dedup ]; then
      args+=(-dup-feeds 2 -unified -payload binary); default=(leader0 nats)
      export LEADER0_CONFIG=./cluster-dedup.json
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
      python3 "$root/scripts/check-batching.py" "$root/results/$label.json" "${BATCH_LINGER:-0s}" "${BATCH_BYTES:-1048576}" "${BATCH_RECORDS:-4096}"; then
      echo "== have results/$label.json" >&2
      if [ "$scenario" = saturate-dedup ]; then
        python3 "$root/scripts/check-integrity.py" "$root/results/$label.json" || failed=1
      fi
      continue
    fi
    if LABEL="$label" "$root/scripts/run.sh" "$s" "${args[@]}"; then
      if [ "$scenario" = saturate-dedup ]; then
        python3 "$root/scripts/check-integrity.py" "$root/results/$label.json" | tee "$root/results/$label.integrity.txt" || failed=1
      fi
    else
      echo "== $label failed" >&2
      failed=1
      execution_failed=1
    fi
  done
done
if [ "$execution_failed" = 1 ]; then
  echo "== incomplete scenario; leaving existing summary unchanged" >&2
  exit 1
fi
[ "${SKIP_SUMMARY:-0}" = 1 ] || "$root/scripts/update-readme.sh" "$scenario"
exit "$failed"
