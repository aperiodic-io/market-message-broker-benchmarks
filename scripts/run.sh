#!/usr/bin/env bash
# Run the benchmark against one system.
#
#   scripts/run.sh <system> [mdbench flags...]
#
# Brings up systems/<system>/compose.yaml (all broker containers share CPUs 0-2), runs mdbench
# in a container on CPU 3 on the same network, samples every container's CPU, memory and disk
# writes from its cgroup, writes results/<label>.json, and tears the system down.
# Environment: LABEL (default: the system), KEEP=1 leaves the system running,
# BENCH_CPUS (default 3), BROKER_CPUS (default 0-2; also edit the compose files).
# BATCH_LINGER (default 0), BATCH_BYTES (default 1048576), BATCH_RECORDS (default 4096), shared by every driver.
# The client log is kept as results/raw/<label>.mdbench.log.
# NETEM_US adds this one-way delay only between broker containers (default 0).
set -euo pipefail
system=$1; shift
root=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$root/.cache"
exec 9>"$root/.cache/mdbench.lock"
flock -n 9 || { echo "another benchmark is already using the mdb project" >&2; exit 1; }
dir="$root/systems/$system"
label=${LABEL:-$system}
[ -f "$dir/compose.yaml" ] || { echo "no such system: $system" >&2; exit 1; }
free_kib=$(df -Pk "$root" | awk 'NR==2 {print $4}')
if [ "$free_kib" -lt "$(( ${MIN_FREE_GIB:-0} * 1048576 ))" ]; then
  echo "insufficient free disk for $label: $free_kib KiB (minimum ${MIN_FREE_GIB} GiB)" >&2
  exit 1
fi
# shellcheck disable=SC1091
source "$dir/env"
mkdir -p "$root/results/raw/$(dirname "$label")" "$root/results/$(dirname "$label")"
work=$(mktemp -d)
project=mdb
compose=(docker compose -p "$project" -f "$dir/compose.yaml")

down() { "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true; }
cleanup() {
  [ -n "${sampler:-}" ] && kill "$sampler" 2>/dev/null || true
  [ -n "${diskwatch:-}" ] && kill "$diskwatch" 2>/dev/null || true
  docker rm -f mdbench >/dev/null 2>&1 || true
  [ -n "${KEEP:-}" ] || down
  rm -rf "$work"
}
trap cleanup EXIT

# MDBENCH_BIN runs that prebuilt client binary as is; otherwise bin/mdbench is rebuilt from the
# working tree (so editing the source during a suite changes the runs that follow: pin it then).
if [ -n "${MDBENCH_BIN:-}" ]; then
  mdbench_bin=$(realpath "$MDBENCH_BIN")
else
  "$root/scripts/build.sh" >/dev/null
  mdbench_bin=$root/bin/mdbench
fi
cache_dir=${CACHE_DIR:-$root/.cache/messages}
mkdir -p "$cache_dir"
docker rm -f mdbench >/dev/null 2>&1 || true
# saturation runs write far faster than the replay: each system's env caps its retention
satopts=""
for a in "$@"; do if [ "$a" = -saturate ]; then satopts="${SATURATE_OPTS:-}"; fi; done
down
docker network rm mdb >/dev/null 2>&1 || true
echo "== $label: starting $system" >&2
"${compose[@]}" up -d >/dev/null
[ -x "$dir/post-up.sh" ] && "$dir/post-up.sh"
containers=$("${compose[@]}" ps --format '{{.Name}}' | sort | tr '\n' ' ')
# which broker build ran, per container: the image reference and the local image id
broker_images=$(for c in $containers; do docker inspect -f "$c={{.Config.Image}},id={{.Image}}" "$c"; done | tr '\n' ' ')
# and how it was started (e.g. Leader0's --threads), per container
broker_commands=$(for c in $containers; do docker inspect -f "$c={{join .Config.Cmd \" \"}}" "$c"; done | tr '\n' '\t')
if [ "${PIN_THREE_NODES:-0}" = 1 ]; then
  read -ra broker_nodes <<< "$containers"
  if [ "${#broker_nodes[@]}" -eq 3 ]; then
    cpu_sets=(0-1 2-3 4-5)
    for i in 0 1 2; do
      docker update --cpuset-cpus "${cpu_sets[$i]}" "${broker_nodes[$i]}" >/dev/null
    done
  else
    echo "== $label: ${#broker_nodes[@]} containers share $BROKER_CPUS; per-node pinning requires exactly three" >&2
  fi
fi
if [ "${NETEM_US:-0}" != 0 ]; then
  # Apply only on broker-to-broker egress. Client traffic uses the undelayed band.
  for src in $containers; do
    pid=$(docker inspect -f '{{.State.Pid}}' "$src")
    nsenter -t "$pid" -n tc qdisc add dev eth0 root handle 1: prio priomap 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1
    nsenter -t "$pid" -n tc qdisc add dev eth0 parent 1:1 handle 10: netem delay "${NETEM_US}us"
    for dst in $containers; do
      [ "$src" = "$dst" ] && continue
      ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$dst")
      [ -n "$ip" ] || { echo "missing broker IP: $dst" >&2; exit 1; }
      nsenter -t "$pid" -n tc filter add dev eth0 protocol ip parent 1: prio 1 u32 match ip dst "$ip/32" flowid 1:1
    done
  done
fi

# GOMAXPROCS and GOGC pass through to the client when set (for experiments; unset by default)
docker run -d --name mdbench --network mdb --cap-add SYS_NICE --cpuset-cpus "${BENCH_CPUS:-3}" --memory 4g \
  ${GOMAXPROCS:+-e GOMAXPROCS="$GOMAXPROCS"} ${GOGC:+-e GOGC="$GOGC"} \
  -v "$mdbench_bin:/usr/local/bin/mdbench:ro" -v "$root/profiles:/profiles:ro" -v "$work:/out" \
  -v "$cache_dir:/cache" \
  public.ecr.aws/docker/library/debian:bookworm-slim \
  mdbench -system "${DRIVER:-$system}" -label "$label" -brokers "$BROKERS" -cache /cache \
  -profile "/profiles/${PROFILE:-binance-usdm-2025-10-10.json}" -out /out/result.json \
  -opt "linger=${BATCH_LINGER:-0}" -opt "batch_bytes=${BATCH_BYTES:-1048576}" -opt "batch_records=${BATCH_RECORDS:-4096}" ${OPTS:-} $satopts ${CPUPROFILE:+-cpuprofile /out/cpu.prof} "$@" >/dev/null
(
  while true; do
    available=$(df -Pk "$root" | awk 'NR==2 {print $4}')
    if [ "$available" -lt "$(( ${DISK_RESERVE_GIB:-3} * 1048576 ))" ]; then
      echo "== $label: disk reserve breached; stopping benchmark" >&2
      docker kill mdbench >/dev/null 2>&1 || true
      exit 1
    fi
    sleep 5
  done
) 9>&- &
diskwatch=$!
python3 "$root/scripts/sample.py" "$work/resources.csv" $containers mdbench 9>&- &
sampler=$!
docker logs -f mdbench 2>&1 9>&- | tee "$work/mdbench.log" 9>&- &
logger=$!
# a system that stalls must not hang the suite: the profile is 18 minutes, so 45 is generous
code=$(timeout "${RUN_TIMEOUT:-2700}" docker wait mdbench) || { docker kill mdbench >/dev/null 2>&1; code=timeout; }
wait "$logger" 2>/dev/null || true
cp "$work/mdbench.log" "$root/results/raw/$label.mdbench.log" 2>/dev/null || true
# CPUPROFILE=1: the client's CPU profile (go tool pprof bin/mdbench <file>)
[ -z "${CPUPROFILE:-}" ] || cp "$work/cpu.prof" "$root/results/raw/$label.cpu.prof" 2>/dev/null || true
docker rm mdbench >/dev/null
[ "$code" = 0 ] || { echo "mdbench failed ($code)" >&2; exit 1; }
kill "$sampler" 2>/dev/null || true; sampler=
kill "$diskwatch" 2>/dev/null || true; diskwatch=
"${compose[@]}" logs --no-color > "$root/results/raw/$label.log" 2>&1 || true
python3 "$root/scripts/merge_resources.py" "$work/result.json" "$work/resources.csv" "$root/results/$label.json"
harness=$(sha256sum "$mdbench_bin" | cut -c1-16)
harness_rev=$(go version -m "$mdbench_bin" 2>/dev/null | awk '{split($2, kv, "=")} kv[1]=="vcs.revision"{r=kv[2]} kv[1]=="vcs.modified"{m=kv[2]} END{print r (m=="true"?"+modified":"")}')
python3 - "$root/results/$label.json" "${NETEM_US:-0}" "${BENCH_CPUS:-3}" "${PIN_THREE_NODES:-0}" "$broker_images" "$harness" "$harness_rev" "$broker_commands" <<'PY'
import json, sys
p, delay, client_cpus, pinned, images, harness, harness_rev, commands = sys.argv[1:]
with open(p) as f: r = json.load(f)
# which client build measured this: the binary's hash and the commit it was built from
r["harness"] = {"binary_sha256_16": harness, "revision": harness_rev}
r["broker_one_way_delay_us"] = int(delay)
r["client_cpuset"] = client_cpus
r["pin_three_nodes_requested"] = pinned == "1"
r["broker_images"] = dict(i.split("=", 1) for i in images.split())
r["broker_commands"] = dict(i.split("=", 1) for i in commands.split("\t") if "=" in i)
# the machine, so later runs can be compared: CPU, cores, memory, disk, kernel, virtualization
import os, platform, re, subprocess
def sh(*a):
    try: return subprocess.run(a, capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception: return ""
cpu = dict(re.findall(r"^([^:]+):\s*(.*)$", sh("lscpu"), re.M))
root_dev = sh("findmnt", "-no", "SOURCE", "--target", os.path.dirname(p))
disk = sh("lsblk", "-ndo", "PKNAME", root_dev) or os.path.basename(root_dev)
mem_kib = int(re.search(r"MemTotal:\s+(\d+)", open("/proc/meminfo").read()).group(1))
r["host"] = {
    "cpu_model": cpu.get("Model name", ""), "logical_cpus": os.cpu_count(),
    "threads_per_core": cpu.get("Thread(s) per core", ""), "hypervisor": cpu.get("Hypervisor vendor", "none"),
    "memory_gib": round(mem_kib / 2**20, 1), "kernel": platform.release(),
    "disk": {"device": disk, "model": sh("lsblk", "-ndo", "MODEL", "/dev/" + disk),
             "rotational": sh("lsblk", "-ndo", "ROTA", "/dev/" + disk) == "1",
             "filesystem": sh("findmnt", "-no", "FSTYPE", "--target", os.path.dirname(p))},
    "vendor": " ".join(sh("cat", f"/sys/devices/virtual/dmi/id/{k}") for k in ("sys_vendor", "product_name")).strip(),
    "docker": sh("docker", "version", "--format", "{{.Server.Version}}"),
}
with open(p, "w") as f: json.dump(r, f, indent=1); f.write("\n")
PY
cp "$work/resources.csv" "$root/results/raw/$label.resources.csv"
[ -f "$work/cpu.prof" ] && cp "$work/cpu.prof" "$root/results/raw/$label.cpu.prof"
echo "== $label: wrote results/$label.json" >&2
