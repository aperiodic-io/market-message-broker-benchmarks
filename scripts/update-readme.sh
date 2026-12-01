#!/usr/bin/env bash
# Regenerate the charts and the results table, and put the table into README.md between
# <!-- TABLE --> and <!-- /TABLE -->.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scenario=${1:-replay-1x}
table=$(python3 "$root/scripts/report.py" --scenario "$scenario" "$root"/results/"$scenario"/*.json)
printf '%s\n' "$table" > "$root/results/$scenario/README.md"
# only the main scenario's table lives in README.md
[ "$scenario" = replay-1x ] || exit 0
python3 - "$root/README.md" "$root/results/$scenario/README.md" <<'PY'
import re, sys
readme, table = open(sys.argv[1]).read(), open(sys.argv[2]).read().strip()
out = re.sub(r"<!-- TABLE -->.*?<!-- /TABLE -->", "<!-- TABLE -->\n" + table.replace("\\", "\\\\") + "\n<!-- /TABLE -->", readme, flags=re.S)
open(sys.argv[1], "w").write(out)
PY
