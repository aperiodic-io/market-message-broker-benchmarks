#!/usr/bin/env python3
"""Pass only when a duplicate-feed run delivered every acknowledged event once, in each
publisher's order, and, for systems that promise one sequence per stream, in one order
across publishers.

With two feed handlers each event reaches the stream twice, from two publishers (two
writers), and the system keeps one copy. Each publisher's order is promised by every system
here. A total order across publishers is promised only by systems with one sequence per
stream (NATS JetStream); Leader0 orders a plain stream per writer log and lists "total order
across multiple writers" among its non-guarantees, so for it that count is reported, not
failed. Results from before the per-publisher check (no reordered_across_feeds field)
counted only the cross-publisher order as reordered.
"""
import json
import sys

TOTAL_ORDER = {"nats"}  # systems whose stream has one sequence across publishers

with open(sys.argv[1]) as f:
    result = json.load(f)
issues, notes = [], []
if not result.get("unified"):
    issues.append("unified topic not enabled")
if result.get("dup_feeds", 1) < 2:
    issues.append("duplicate feeds not enabled")
if result.get("failed"):
    issues.append(f"{result['failed']} publish failures")
total = result["system"] in TOTAL_ORDER
for i, consumer in enumerate(result["consumer"]):
    for key in ("missing", "duplicates", "reordered", "malformed"):
        if consumer.get(key, 0):
            what = key if key != "reordered" or "reordered_across_feeds" not in consumer else "reordered within a publisher"
            issues.append(f"subscriber {i}: {consumer[key]} {what}")
    across = consumer.get("reordered_across_feeds", 0)
    if across:
        (issues if total else notes).append(f"subscriber {i}: {across} reordered across publishers")
line = "FAIL " + "; ".join(issues) if issues else "PASS"
if notes:
    line += " (not promised, not failed: " + "; ".join(notes) + ")"
print(f"{sys.argv[1]}: {line}")
sys.exit(bool(issues))
