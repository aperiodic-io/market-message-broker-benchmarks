#!/usr/bin/env python3
"""Summarize live subscribers separately from slow and catch-up subscribers."""
import json
import sys
from cpu_budget import client_limit

with open(sys.argv[1]) as f:
    result = json.load(f)
slow, late = result.get("slow_consumer", 0), result.get("late_consumer", 0)
live = [c for i, c in enumerate(result["consumer"], 1) if i not in (slow, late)]
if not live or not slow or not late:
    raise SystemExit("expected live, slow, and late subscribers")
client = (result.get("resources", {}).get("client") or {}).get("cpu_cores_busiest_10s")
limit = client_limit(result, sys.argv[2] if len(sys.argv) > 2 and sys.argv[2] else None)
sla = float(sys.argv[3]) if len(sys.argv) > 3 else 10.0
defects = sum(sum(c.get(k, 0) for k in ("missing", "duplicates", "reordered", "malformed")) for c in live)
status = "INVALID_CLIENT_CPU" if client is None or limit is None or client >= limit else "FAIL" if defects or result["failed"] or not result["e2e"]["count"] or result["e2e"]["p99_ms"] >= sla else "PASS"
print(f"{sys.argv[1]}: {status}; live p99={result['e2e']['p99_ms']} ms; live defects={defects}; publish failures={result['failed']}; client cores={client}")
for name, idx in (("slow", slow), ("late", late)):
    c = result["consumer"][idx-1]
    print(f"{name}: received={c['received']} missing={c['missing']} reordered={c['reordered']} p99={c['e2e']['p99_ms']} ms")
