#!/usr/bin/env bash
# Wait until the HA group is up: redundancy up and the primary active.
set -euo pipefail
status() {
  docker exec solace-0 curl -s -u admin:admin -X POST -H "content-type: application/xml" \
    -d "<rpc><show><redundancy/></show></rpc>" http://localhost:8080/SEMP 2>/dev/null || true
}
for _ in $(seq 1 120); do
  out=$(status)
  if grep -q "<redundancy-status>Up" <<<"$out" && grep -q "<activity>Local Active" <<<"$out"; then exit 0; fi
  sleep 5
done
echo "solace HA group did not come up:" >&2
grep -oE "<(redundancy-status|activity|detail-reason)>[^<]*" <<<"$out" >&2 || true
exit 1
