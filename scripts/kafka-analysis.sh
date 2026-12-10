#!/usr/bin/env bash
# Why Kafka is slow in the real-time load and fast at saturation: records per produce request.
# Short runs of the real-time load's busiest window (offset 9: a minute before the spike) at the
# driver's linger (1 ms) and the Java client's default (5 ms), Leader0 at the same two lingers,
# and a Kafka saturation run. The driver logs records per batch and produce requests every
# 10 s (batch_stats); the lines go to results/kafka-analysis/raw/batch-stats.log.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$root/results/kafka-analysis/raw"
log="$root/results/kafka-analysis/raw/batch-stats.log"
run() {
  local label=$1 sys=$2; shift 2
  local linger=${BATCH_LINGER:-1ms} bytes=${BATCH_BYTES:-65536} arg
  for arg in "$@"; do
    case "$arg" in linger=*) linger=${arg#linger=};; batch_bytes=*) bytes=${arg#batch_bytes=};; esac
  done
  if [ -f "$root/results/kafka-analysis/$label.json" ] && [ -z "${FORCE:-}" ] && \
    python3 "$root/scripts/check-batching.py" "$root/results/kafka-analysis/$label.json" "$linger" "$bytes"; then return; fi
  LABEL=kafka-analysis/$label "$root/scripts/run.sh" "$sys" "$@" 2>&1 | grep -E '^== |kafka batches|saturated|: replay|wrote' >> "$log" || echo "== $label failed" >> "$log"
}
window=(-warmup 1 -minutes 4 -offset 9)
run replay-linger1ms kafka "${window[@]}" -opt batch_stats=true
run replay-linger5ms kafka "${window[@]}" -opt batch_stats=true -opt linger=5ms
run leader0-replay-linger1ms leader0 "${window[@]}" -opt linger=1ms
run leader0-replay-linger5ms leader0 "${window[@]}" -opt linger=5ms
BROKER_CPUS=0-1 BENCH_CPUS=2-3 run saturate kafka -saturate -warmup 1 -minutes 2 -drain 60s -shards 8 -in-flight 200000 -opt batch_stats=true
