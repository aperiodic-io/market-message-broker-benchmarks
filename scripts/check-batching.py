#!/usr/bin/env python3
"""Exit successfully only if a result used the requested normalized policy."""
import json
import sys

try:
    with open(sys.argv[1]) as f:
        result = json.load(f)
    opts = result.get("options", {})
    matches = (
        result.get("batching_policy_version") == 1
        and opts.get("linger") == sys.argv[2]
        and opts.get("batch_bytes") == sys.argv[3]
    )
except (OSError, ValueError):
    matches = False
sys.exit(0 if matches else 1)
