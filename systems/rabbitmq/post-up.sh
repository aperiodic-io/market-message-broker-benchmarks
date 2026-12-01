#!/usr/bin/env bash
# Wait until the 3 nodes form one cluster.
set -euo pipefail
for _ in $(seq 1 120); do
  n=$(docker exec rmq-0 rabbitmqctl cluster_status --formatter json 2>/dev/null | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["running_nodes"]))' 2>/dev/null || echo 0)
  [ "$n" = 3 ] && exit 0
  sleep 2
done
echo "rabbitmq cluster did not form" >&2; exit 1
