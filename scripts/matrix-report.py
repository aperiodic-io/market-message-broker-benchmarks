#!/usr/bin/env python3
"""Summarize measured points; exclude saturated clients from the Pareto set."""
import argparse
import csv
import json
from pathlib import Path
from cpu_budget import client_limit

parser = argparse.ArgumentParser()
parser.add_argument("paths", nargs="+")
parser.add_argument("--client-limit", type=float)
args = parser.parse_args()
points = []
for pattern in args.paths:
    for path in sorted(Path().glob(pattern)):
        with path.open() as f:
            r = json.load(f)
        resources = r.get("resources") or {}
        client = (resources.get("client") or {}).get("cpu_cores_busiest_10s")
        broker = resources.get("broker_cpu_cores")
        defects = r["failed"] + sum(sum(c.get(k, 0) for k in ("missing", "duplicates", "reordered", "malformed")) for c in r["consumer"])
        limit = client_limit(r, args.client_limit)
        # v2 Kafka/Redpanda runs had no record cap; other drivers' v2 policy is unchanged in v3.
        policy_ok = r.get("batching_policy_version") == 3 or (
            r.get("batching_policy_version") == 2 and r["system"] not in ("kafka", "redpanda"))
        valid = (policy_ok and r["warmup_s"] > 0
                 and client is not None and limit is not None and client < limit and broker is not None
                 and r["e2e"]["count"] > 0 and not defects)
        points.append({"path":str(path), "system":r["system"], "linger":r["options"]["linger"],
                       "effective_linger": "none (async publish)" if r["system"] in ("nats", "nats-core") else r["options"]["linger"],
                       "scale":r["scale"], "acked_per_s":r["throughput"]["acked_per_s"],
                       "p99_ms":r["e2e"]["p99_ms"], "broker_cores":broker,
                       "client_busiest_cores":client, "defects":defects, "valid":valid,
                       "durability": ("client-buffer" if r["system"] == "nats-core" else r["options"].get("acks", "all") if r["system"] in ("kafka", "redpanda") else "broker-native"),
                       "one_way_us":r.get("broker_one_way_delay_us", 0), "consumers":r["consumers"],
                       "payload":r.get("payload_format", "json"), "unified":r.get("unified", False),
                       "partitions":r["partitions"], "shards":r["producer_shards"]})
for p in points:
    # Compare points within one system and durability mode; do not rank a Core
    # NATS client acceptance against durable broker acknowledgements.
    candidates = [q for q in points if q["valid"] and all(
        q[k] == p[k] for k in ("system", "durability", "one_way_us", "consumers", "payload", "unified", "partitions", "shards"))]
    p["pareto"] = p["valid"] and not any(q["acked_per_s"] >= p["acked_per_s"] and q["p99_ms"] <= p["p99_ms"] and q["broker_cores"] <= p["broker_cores"] and (q["acked_per_s"] > p["acked_per_s"] or q["p99_ms"] < p["p99_ms"] or q["broker_cores"] < p["broker_cores"]) for q in candidates)
if points:
    import sys
    writer=csv.DictWriter(sys.stdout, fieldnames=points[0].keys()); writer.writeheader(); writer.writerows(points)
