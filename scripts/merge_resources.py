#!/usr/bin/env python3
"""Add the broker containers' resource usage over the measured window to a result.

    merge_resources.py <result.json> <resources.csv> <out.json>
"""
import csv
import json
import sys
from collections import defaultdict
from datetime import datetime

res = json.load(open(sys.argv[1]))
rows = defaultdict(list)
for r in csv.DictReader(open(sys.argv[2])):
    rows[r["container"]].append((float(r["t"]), int(r["cpu_ns"]), int(r["mem_bytes"]), int(r["disk_write_bytes"]),
                                 int(r.get("rss_bytes") or 0)))

start = datetime.fromisoformat(res["started_at"].replace("Z", "+00:00")).timestamp()
t0, t1 = start + res["warmup_s"], start + res["warmup_s"] + res["measured_s"]
per = {}
client = None
tot_cpu = tot_disk = 0.0
peak_mem_sum = defaultdict(float)
peak_rss_sum = defaultdict(float)
for name, xs in rows.items():
    w = [x for x in xs if t0 <= x[0] <= t1]
    if len(w) < 2:
        continue
    secs = w[-1][0] - w[0][0]
    cores = (w[-1][1] - w[0][1]) / 1e9 / secs
    disk = (w[-1][3] - w[0][3]) / secs
    peak = max(x[2] for x in w)
    if name == "mdbench":
        # the busiest 10 s matters: a saturated client would make every system look slow
        busiest = max(((b[1] - a[1]) / 1e9 / (b[0] - a[0]) for a, b in zip(w, w[10:]) if b[0] > a[0]), default=cores)
        client = {"cpu_cores": round(cores, 3), "cpu_cores_busiest_10s": round(busiest, 3), "mem_peak_mb": round(peak / 2**20)}
        continue
    # sample.py writes every container of one round with the same t: sum the brokers per round
    for x in w:
        peak_mem_sum[x[0]] += x[2]
        peak_rss_sum[x[0]] += x[4]
    per[name] = {"cpu_cores": round(cores, 3), "mem_peak_mb": round(peak / 2**20), "rss_peak_mb": round(max(x[4] for x in w) / 2**20), "disk_write_mb_s": round(disk / 1e6, 2)}
    tot_cpu += cores
    tot_disk += disk
res["resources"] = {
    "broker_cpu_cores": round(tot_cpu, 3),
    # memory less inactive page cache (includes page cache in active use), peak of the sum
    "broker_mem_peak_mb": round(max(peak_mem_sum.values(), default=0) / 2**20),
    # the processes' own resident memory (no page cache), peak of the sum; 0 where not sampled
    "broker_rss_peak_mb": round(max(peak_rss_sum.values(), default=0) / 2**20),
    # (cgroup v1 does not charge page-cache writeback to the container, so this is often 0)
    "broker_disk_write_mb_s": round(tot_disk / 1e6, 2),
    "cpu_us_per_msg": round(tot_cpu * 1e6 / res["avg_msgs_per_s"], 3) if res.get("avg_msgs_per_s") else None,
    "containers": per,
    # the benchmark client (generator, publishers, subscribers) on its own core
    "client": client,
}
with open(sys.argv[3], "w") as f:
    json.dump(res, f, indent=1)
    f.write("\n")
