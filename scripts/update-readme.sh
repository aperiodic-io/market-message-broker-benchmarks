#!/usr/bin/env bash
# Regenerate a scenario's tables (results/<scenario>/README.md) and charts, and fill README.md's
# tables between their markers:
#   replay-1x:   <!-- TABLE --> (latency), <!-- TABLE-RES --> (CPU, memory, throughput)
#   saturate:    <!-- TABLE-SAT -->
#   saturate-dedup: <!-- TABLE-DEDUP -->
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scenario=${1:-replay-1x}
files=("$root"/results/"$scenario"/*.json)
report() { python3 "$root/scripts/report.py" --scenario "$scenario" "$@" "${files[@]}"; }
fill() {  # marker, table
  python3 - "$root/README.md" "$1" "$2" <<'PY'
import re, sys
path, mark, table = sys.argv[1], sys.argv[2], sys.argv[3].strip()
readme = open(path).read()
pat = r"<!-- " + re.escape(mark) + r" -->.*?<!-- /" + re.escape(mark) + r" -->"
if re.search(pat, readme, flags=re.S):
    readme = re.sub(pat, lambda _: "<!-- " + mark + " -->\n" + table + "\n<!-- /" + mark + " -->", readme, flags=re.S)
    open(path, "w").write(readme)
PY
}
case $scenario in
  saturate)
    sat=$(report --table saturation --charts)
    printf '%s\n' "$sat" > "$root/results/$scenario/README.md"
    fill TABLE-SAT "$sat" ;;
  saturate-dedup)
    sat=$(report --table saturation)
    printf '%s\n' "$sat" > "$root/results/$scenario/README.md"
    fill TABLE-DEDUP "$sat" ;;
  *)
    if [ "$scenario" = replay-1x ]; then lat=$(report --charts); else lat=$(report); fi
    res=$(report --table resources)
    printf '## Latency\n\n%s\n\n## CPU, memory and throughput\n\n%s\n' "$lat" "$res" > "$root/results/$scenario/README.md"
    case $scenario in
      replay-1x) fill TABLE "$lat"; fill TABLE-RES "$res" ;;
    esac ;;
esac
# the sweep, fanout, deduplication and failover charts (docs/img/), from whatever is in results/
python3 "$root/scripts/charts.py" >/dev/null
