#!/usr/bin/env bash
# Regenerate the charts and the results table, and put the table into README.md between
# <!-- TABLE --> and <!-- /TABLE -->.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scenario=${1:-replay-1x}
table=$(python3 "$root/scripts/report.py" --scenario "$scenario" "$root"/results/"$scenario"/*.json)
printf '%s\n' "$table" > "$root/results/$scenario/README.md"
# README.md holds the main scenario's table between <!-- TABLE --> markers and the 0.1x
# scenario's between <!-- TABLE-0.1x --> markers
case $scenario in replay-1x) mark=TABLE ;; replay-0.1x) mark=TABLE-0.1x ;; *) exit 0 ;; esac
python3 - "$root/README.md" "$root/results/$scenario/README.md" "$mark" <<'PY'
import re, sys
readme, table, mark = open(sys.argv[1]).read(), open(sys.argv[2]).read().strip(), sys.argv[3]
out = re.sub(r"<!-- " + re.escape(mark) + r" -->.*?<!-- /" + re.escape(mark) + r" -->",
             lambda _: "<!-- " + mark + " -->\n" + table + "\n<!-- /" + mark + " -->", readme, flags=re.S)
open(sys.argv[1], "w").write(out)
PY
