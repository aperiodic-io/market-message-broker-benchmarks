#!/usr/bin/env python3
"""Pass only when duplicate-feed runs retain strict cross-channel symbol order."""
import json
import sys

with open(sys.argv[1]) as f:
    result = json.load(f)
issues = []
if not result.get("unified"):
    issues.append("unified topic not enabled")
if result.get("dup_feeds", 1) < 2:
    issues.append("duplicate feeds not enabled")
if result.get("failed"):
    issues.append(f"{result['failed']} publish failures")
for i, consumer in enumerate(result["consumer"]):
    for key in ("missing", "duplicates", "reordered", "malformed"):
        if consumer.get(key, 0):
            issues.append(f"subscriber {i}: {consumer[key]} {key}")
print(f"{sys.argv[1]}: {'FAIL ' + '; '.join(issues) if issues else 'PASS'}")
sys.exit(bool(issues))
