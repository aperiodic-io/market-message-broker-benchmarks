#!/usr/bin/env bash
# Run a scenario for every system, one after the other (skipping runs that have results).
#
#   scripts/run-all.sh [scenario] [systems...]
#
# Scenarios:
#   replay-1x       the market as it was: 3 + 15 minutes per system (~20 minutes)
#   replay-0.1x     the same at a tenth of the rate (under Solace Standard's 10k msg/s cap)
#   saturate        as fast as each system takes the messages: RUNS (3) runs of 1 + 5 minutes
#   saturate-dedup  the same with every message published by two feed handlers, deduplicated
#                   by the system (NATS JetStream, Precog)
# Results go to results/<scenario>/<system>[-r<n>].json; then the tables and charts are made.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scenario=${1:-replay-1x}; shift || true
systems=("$@")
runs=1
case $scenario in
  replay-1x) args=(-scale 1); default=(null precog kafka redpanda nats pulsar rabbitmq iggy valkey questdb) ;;
  replay-0.1x) args=(-scale 0.1); default=(null solace precog kafka) ;;
  saturate|saturate-dedup)
    # The client gets 2 cores so that it is not the limit, the system the other 2. 8 publishers
    # and up to SAT_IN_FLIGHT messages unacknowledged, so that no client-side pipeline caps a
    # system. Precog runs a build of the latest main with its multi-threaded runtime (its
    # setting for peak throughput); the replay used the pinned release image.
    export BROKER_CPUS=0-1 BENCH_CPUS=2-3
    export PRECOG_IMAGE=${PRECOG_IMAGE:-precog-node:main} PRECOG_RUNTIME=multi-thread
    args=(-saturate -warmup 1 -minutes "${SAT_MINUTES:-5}" -drain 60s -shards 8 -in-flight "${SAT_IN_FLIGHT:-200000}")
    runs=${RUNS:-3}
    default=(null precog kafka redpanda nats pulsar rabbitmq iggy valkey questdb solace)
    if [ "$scenario" = saturate-dedup ]; then
      args+=(-dup-feeds 2); default=(precog nats)
      export PRECOG_CONFIG=./cluster-dedup.json
    fi ;;
  *) echo "unknown scenario $scenario" >&2; exit 1 ;;
esac
[ ${#systems[@]} -gt 0 ] || systems=("${default[@]}")
mkdir -p "$root/results/$scenario"
for s in "${systems[@]}"; do
  n=$runs
  case $s in null|solace) n=1 ;; esac  # the harness's ceiling and a licence cap: one run each
  for i in $(seq 1 "$n"); do
    label="$scenario/$s"; [ "$runs" -gt 1 ] && label="$scenario/$s-r$i"
    # resume: a run with a result is not run again (FORCE=1 runs it anyway)
    if [ -f "$root/results/$label.json" ] && [ -z "${FORCE:-}" ]; then echo "== have results/$label.json" >&2; continue; fi
    LABEL="$label" "$root/scripts/run.sh" "$s" "${args[@]}" || echo "== $label failed" >&2
  done
done
"$root/scripts/update-readme.sh" "$scenario"
