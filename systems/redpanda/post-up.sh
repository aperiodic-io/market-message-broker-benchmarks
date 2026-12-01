#!/usr/bin/env bash
# Wait for the cluster, then ack before fsync (the durability class of every system here).
set -euo pipefail
RPK="docker exec redpanda-0 rpk"
for _ in $(seq 1 90); do $RPK cluster health 2>/dev/null | grep -q "Healthy:.*true" && break; sleep 2; done
$RPK cluster config set write_caching_default true >/dev/null
$RPK cluster config set auto_create_topics_enabled false >/dev/null
