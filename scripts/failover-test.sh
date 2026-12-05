#!/usr/bin/env bash
# Inject one broker stop into a disposable run. Inspect leadership beforehand;
# choosing a container alone does not establish that it leads any partition.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
system=${1:?usage: failover-test.sh SYSTEM CONTAINER}; node=${2:?supply broker container name}
label="failover/$system-$node"
mkdir -p "$root/results/failover"
event=$(mktemp)
runner=
cleanup() { [ -z "$runner" ] || kill "$runner" 2>/dev/null || true; rm -f "$event"; }
trap cleanup EXIT
LABEL="$label" "$root/scripts/run.sh" "$system" -offset "${OFFSET:-9}" -warmup 1 -minutes 2 -drain 120s > "$root/results/failover/$system-$node.run.log" 2>&1 &
runner=$!
for _ in $(seq 1 600); do
  kill -0 "$runner" 2>/dev/null || { wait "$runner"; exit 1; }
  if docker logs mdbench 2>&1 | grep -q "starting$"; then break; fi
  sleep 1
done
docker logs mdbench 2>&1 | grep -q "starting$" || { echo "benchmark did not start" >&2; exit 1; }
# Select a known broker and record the precise action. Never kill arbitrary containers.
docker compose -p mdb -f "$root/systems/$system/compose.yaml" ps --format '{{.Name}}' | grep -Fxq "$node" || { echo "node not in benchmark compose project" >&2; exit 1; }
sleep "${FAILOVER_AFTER:-90}"
date -u +%FT%TZ > "$event"
docker kill "$node" >/dev/null
wait "$runner"; runner=
python3 - "$root/results/$label.json" "$event" "$node" <<'PY'
import json,sys
p,event,node=sys.argv[1:]
with open(p) as f:r=json.load(f)
r["failure_injection"]={"node":node,"killed_at":open(event).read().strip(),"leader_verified":False}
with open(p,"w") as f:json.dump(r,f,indent=1);f.write("\n")
PY
