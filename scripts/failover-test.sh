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
date -u +%FT%T.%NZ > "$event"
docker kill "$node" >/dev/null
wait "$runner"; runner=
python3 - "$root/results/$label.json" "$event" "$node" <<'PY'
import datetime,json,sys
p,event,node=sys.argv[1:]
with open(p) as f:r=json.load(f)
killed_at = open(event).read().strip()
parse = lambda s: datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
elapsed = (parse(killed_at) - parse(r["started_at"])).total_seconds()
# One-second buckets measure visible delivery interruption, not the underlying
# election duration. The bucket containing the kill can contain pre-kill traffic.
later = [s for s in r.get("timeline", []) if s["t"] > elapsed]
empty = 0
for s in later:
    if s["recv"]:
        break
    empty += 1
defects = sum(sum(c.get(k, 0) for k in ("missing", "duplicates", "reordered", "malformed")) for c in r["consumer"])
r["failure_injection"]={"node":node,"killed_at":killed_at,"leader_verified":False,
    "empty_delivery_seconds_after_kill":empty if later else None,
    "max_minute_p999_ms":max((m.get("p999_ms", 0) for m in r.get("minutes", [])), default=None),
    "zero_loss_and_ordering_verified":r["sent"] == r["acked"] and not r["failed"] and not defects}
with open(p,"w") as f:json.dump(r,f,indent=1);f.write("\n")
PY
