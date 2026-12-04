#!/usr/bin/env python3
"""Sample the CPU and memory of a set of containers from their cgroups once a second.

    sample.py <out.csv> <container>...      (runs until killed)

Works with cgroup v1 (cpuacct, memory controllers) and v2 (unified). Writes
t,container,cpu_ns,mem_bytes,disk_write_bytes,rss_bytes rows: mem_bytes is the container's memory
less its inactive page cache (what `docker stats` shows); rss_bytes is its processes' own
resident memory, without page cache.
"""
import os
import subprocess
import sys
import time


def cgroup_paths(cid):
    pid = subprocess.check_output(["docker", "inspect", "-f", "{{.State.Pid}}", cid], text=True).strip()
    paths = {}
    with open(f"/proc/{pid}/cgroup") as f:
        for line in f:
            _, ctrls, path = line.strip().split(":", 2)
            for c in (ctrls.split(",") if ctrls else ["unified"]):
                paths[c] = path
    return paths


def read(path, default=0):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return None


def sample(paths):
    if "unified" in paths and os.path.exists("/sys/fs/cgroup/cgroup.controllers"):
        base = "/sys/fs/cgroup" + paths["unified"]
        stat = dict(l.split() for l in (read(base + "/cpu.stat") or "").splitlines())
        cpu = int(stat.get("usage_usec", 0)) * 1000
        mem = int((read(base + "/memory.current") or "0").strip())
        io = 0
        for line in (read(base + "/io.stat") or "").splitlines():
            for kv in line.split()[1:]:
                k, v = kv.split("=")
                if k == "wbytes":
                    io += int(v)
        mstat = dict(l.split() for l in (read(base + "/memory.stat") or "").splitlines())
        return cpu, mem, io, int(mstat.get("anon", 0))
    cpu = int((read(f"/sys/fs/cgroup/cpuacct{paths.get('cpuacct', paths.get('cpu,cpuacct', ''))}/cpuacct.usage")
               or read(f"/sys/fs/cgroup/cpu,cpuacct{paths.get('cpu,cpuacct', paths.get('cpuacct', ''))}/cpuacct.usage") or "0").strip())
    mbase = f"/sys/fs/cgroup/memory{paths.get('memory', '')}"
    mstat = dict(l.split() for l in (read(mbase + "/memory.stat") or "").splitlines())
    usage = int((read(mbase + "/memory.usage_in_bytes") or "0").strip())
    mem = usage - int(mstat.get("total_inactive_file", 0))  # what `docker stats` reports
    io = 0
    for line in (read(f"/sys/fs/cgroup/blkio{paths.get('blkio', '')}/blkio.throttle.io_service_bytes") or "").splitlines():
        parts = line.split()
        if len(parts) == 3 and parts[1] == "Write":
            io += int(parts[2])
    return cpu, mem, io, int(mstat.get("total_rss", 0))


def main():
    out, names = sys.argv[1], sys.argv[2:]
    paths = {n: cgroup_paths(n) for n in names}
    with open(out, "w", buffering=1) as f:
        f.write("t,container,cpu_ns,mem_bytes,disk_write_bytes,rss_bytes\n")
        while True:
            t = time.time()
            for n, p in paths.items():
                try:
                    cpu, mem, io, rss = sample(p)
                except Exception:
                    continue
                f.write(f"{t:.3f},{n},{cpu},{mem},{io},{rss}\n")
            time.sleep(max(0, 1 - (time.time() - t)))


if __name__ == "__main__":
    main()
