#!/usr/bin/env python3
"""Make the benchmark's Iggy config from Iggy's default core/server/config.toml.

    make-config.py <upstream config.toml> <out.toml> <version>

Changes: a 3-node VSR cluster on the benchmark network (fixed IPs 172.28.0.20-22), TCP on all
interfaces, HTTP, QUIC and WebSocket off, shards not pinned (the three nodes share their CPUs),
and memory budgets sized for a 3 GB node: the defaults assume a large machine, and with them two
nodes were OOM-killed at 3 GB.
"""
import re
import sys

src, out, version = sys.argv[1], sys.argv[2], sys.argv[3]
budgets = {  # key: value, wherever the key appears
    "wal_bytes_max": '"131080 KiB"',              # the minimum: 128 MiB + 8 KiB per partition
    "repair_memory_bytes_max": '"256 MiB"',
    "transfer_served_cache_bytes_max": '"256 MiB"',
    "client_request_queue_bytes_max": '"64 MiB"',
    # in-memory journals of all partitions (default 8 GiB per node), and the WAL bytes a
    # restart may reload (default 4 GiB): both must fit a 3 GB node
    "journal_memory_node_bytes_max": '"1 GiB"',
    "wal_reload_node_bytes_max": '"512 MiB"',
}
lines, section, text = open(src).read().split("\n"), None, []
skip_nodes = False
for line in lines:
    m = re.match(r"^\[\[?([^\]]+)\]\]?", line)
    if m:
        section = m.group(1)
        skip_nodes = line.startswith("[[cluster.nodes]]")
        if skip_nodes:
            continue
    if skip_nodes:
        continue
    key = line.split("=")[0].strip() if "=" in line and not line.lstrip().startswith("#") else None
    if section in ("http", "quic", "websocket") and key == "enabled":
        line = "enabled = false"
    elif section == "tcp" and key == "address":
        line = 'address = "0.0.0.0:8090"'
    elif section == "cluster" and key == "enabled":
        line = "enabled = true"
    elif section == "sharding" and key == "pin_cores":
        line = "pin_cores = false"
    elif section == "memory_pool" and key == "size":
        line = 'size = "512 MiB"'
    elif section == "data_maintenance.messages" and key == "interval":
        line = 'interval = "10 s"'  # enforce retention every 10 s (default 1 min)
    elif key in budgets:
        line = f"{key} = {budgets[key]}"
    text.append(line)
roster = "\n".join(f'''[[cluster.nodes]]
name = "iggy-{i}"
ip = "172.28.0.{20 + i}"
replica_id = {i}
ports = {{ tcp = 8090, tcp_replica = 9090 }}
''' for i in range(3))
body = "\n".join(text).replace("\n[sharding]", "\n" + roster + "\n[sharding]", 1)
header = f"""# Apache Iggy {version} server config, made by make-config.py from Iggy's default
# core/server/config.toml: a 3-node VSR cluster on the benchmark network; HTTP, QUIC and
# WebSocket off; shards not pinned (the three nodes share their CPUs); memory budgets sized for a
# 3 GB node (memory pool 512 MiB, WAL 128 MiB per partition, served-transfer and repair caches
# 256 MiB, client request queue 64 MiB, journals 1 GiB, WAL reload 512 MiB); retention enforced
# every 10 s.
"""
open(out, "w").write(header + body)
