#!/usr/bin/env bash
# Run the full suite: every system, one after the other, each for the whole profile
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
[ ${#systems[@]} -gt 0 ] || systems=(null precog kafka redpanda nats pulsar rabbitmq iggy valkey)
case $scenario in
  replay-1x) args=(-scale 1) ;;
  stress-4x) args=(-scale 4) ;;
  *) echo "unknown scenario $scenario" >&2; exit 1 ;;
esac
mkdir -p "$root/results/$scenario"
for s in "${systems[@]}"; do
  LABEL="$scenario/$s" "$root/scripts/run.sh" "$s" "${args[@]}" || echo "== $s failed" >&2
done
python3 "$root/scripts/report.py" --scenario "$scenario" "$root"/results/"$scenario"/*.json > "$root/results/$scenario/README.md"
