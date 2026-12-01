#!/usr/bin/env bash
# Run the full suite: every system, one after the other (skipping those with results), each for the whole profile
# (3 minutes of warm-up + 15 measured minutes). About 20 minutes per system.
#
#   scripts/run-all.sh [scenario] [systems...]
#
# Scenarios: replay-1x (the market as it was), stress-4x (every rate x4: a desk taking
# several venues). Results go to results/<scenario>/<system>.json.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scenario=${1:-replay-1x}; shift || true
systems=("$@")
[ ${#systems[@]} -gt 0 ] || systems=(null precog kafka redpanda nats pulsar rabbitmq iggy valkey questdb)
case $scenario in
  replay-1x) args=(-scale 1) ;;
  stress-4x) args=(-scale 4) ;;
  replay-0.1x) args=(-scale 0.1) ;;  # under Solace Standard's 10k msg/s licence cap
  # as fast as each system takes it; the client gets 2 cores so that it is not the limit, and
  # the system the other 2
  saturate) args=(-saturate -warmup 1 -minutes 3 -drain 60s -in-flight 100000); export BROKER_CPUS=0-1 BENCH_CPUS=2-3 ;;
  *) echo "unknown scenario $scenario" >&2; exit 1 ;;
esac
mkdir -p "$root/results/$scenario"
for s in "${systems[@]}"; do
  # resume: a system with a result is not run again (FORCE=1 runs it anyway)
  if [ -f "$root/results/$scenario/$s.json" ] && [ -z "${FORCE:-}" ]; then echo "== $s: have results/$scenario/$s.json" >&2; continue; fi
  LABEL="$scenario/$s" "$root/scripts/run.sh" "$s" "${args[@]}" || echo "== $s failed" >&2
done
"$root/scripts/update-readme.sh" "$scenario"
