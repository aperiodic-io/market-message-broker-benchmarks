#!/usr/bin/env bash
# Sweep identical linger / byte targets over the same cached saturation workload.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
systems=("$@")
[ ${#systems[@]} -gt 0 ] || systems=(kafka redpanda)
export BROKER_CPUS=${BROKER_CPUS:-0-1} BENCH_CPUS=${BENCH_CPUS:-2-3}
export LEADER0_RUNTIME_FLAG=--runtime LEADER0_RUNTIME_ARG=multi-thread
for system in "${systems[@]}"; do
  for linger in ${LINGERS:-1ms 5ms}; do
    for bytes in ${BATCH_SIZES:-65536 1048576}; do
      extra=()
      case "$system" in kafka|redpanda) extra=(-opt batch_stats=true);; esac
      LABEL="batching-audit/$system-$linger-$bytes" \
        BATCH_LINGER="$linger" BATCH_BYTES="$bytes" \
        "$root/scripts/run.sh" "$system" -saturate -warmup "${AUDIT_WARMUP:-1}" \
        -minutes "${AUDIT_MINUTES:-1}" -drain 60s -shards 8 -in-flight 200000 "${extra[@]}"
    done
  done
done
