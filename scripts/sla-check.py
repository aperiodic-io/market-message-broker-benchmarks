#!/usr/bin/env python3
"""Classify an open-loop run; client saturation invalidates rather than passes it."""
import json
import sys
from cpu_budget import client_limit

with open(sys.argv[1]) as f:
    r = json.load(f)
sla = float(sys.argv[2])
limit = client_limit(r, sys.argv[3] if len(sys.argv) > 3 and sys.argv[3] else None)
client = (r.get("resources") or {}).get("client") or {}
cpu = client.get("cpu_cores_busiest_10s")
issues = [sum(c.get(k, 0) for c in r["consumer"]) for k in ("missing", "duplicates", "reordered", "malformed")]
if cpu is None or limit is None or cpu >= limit:
    verdict = "INVALID_CLIENT_CPU"
elif r["failed"] or any(issues) or not r["e2e"]["count"] or r["e2e"]["p99_ms"] >= sla:
    verdict = "FAIL"
else:
    verdict = "PASS"
print(f"{sys.argv[1]}: {verdict} p99={r['e2e']['p99_ms']}ms client_cores={cpu} defects={issues} failed={r['failed']}")
sys.exit(0 if verdict == "PASS" else 1)
