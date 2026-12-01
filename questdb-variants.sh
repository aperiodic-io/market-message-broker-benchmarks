#!/usr/bin/env bash
# QuestDB's materialized-view refresh modes and worker settings, live at 20k trades/s and on a day
# of trades at once (README.md, "Tuning QuestDB"). Usage: questdb-variants.sh <data-dir> [seconds]
set -euo pipefail
data=$1
secs=${2:-180}
here=$(dirname "$0")

# QuestDB's workers spin (yield, then nap) up to 10,000 times before they sleep; a commit every few
# ms never lets them. These make every pool sleep at once when idle, and use fewer threads.
lowspin=(
  QDBCFG_SHARED_WORKER_COUNT=2 QDBCFG_WAL_APPLY_WORKER_COUNT=1 QDBCFG_MAT_VIEW_REFRESH_WORKER_COUNT=1
  QDBCFG_SHARED_WORKER_YIELD_THRESHOLD=1 QDBCFG_SHARED_WORKER_NAP_THRESHOLD=2 QDBCFG_SHARED_WORKER_SLEEP_THRESHOLD=3
  QDBCFG_WAL_APPLY_WORKER_YIELD_THRESHOLD=1 QDBCFG_WAL_APPLY_WORKER_NAP_THRESHOLD=2 QDBCFG_WAL_APPLY_WORKER_SLEEP_THRESHOLD=3
  QDBCFG_MAT_VIEW_REFRESH_WORKER_YIELD_THRESHOLD=1 QDBCFG_MAT_VIEW_REFRESH_WORKER_NAP_THRESHOLD=2 QDBCFG_MAT_VIEW_REFRESH_WORKER_SLEEP_THRESHOLD=3
  QDBCFG_LINE_TCP_IO_WORKER_YIELD_THRESHOLD=1 QDBCFG_LINE_TCP_IO_WORKER_NAP_THRESHOLD=2 QDBCFG_LINE_TCP_IO_WORKER_SLEEP_THRESHOLD=3
  QDBCFG_LINE_TCP_WRITER_WORKER_YIELD_THRESHOLD=1 QDBCFG_LINE_TCP_WRITER_WORKER_NAP_THRESHOLD=2 QDBCFG_LINE_TCP_WRITER_WORKER_SLEEP_THRESHOLD=3
  QDBCFG_HTTP_WORKER_YIELD_THRESHOLD=1 QDBCFG_HTTP_WORKER_NAP_THRESHOLD=2 QDBCFG_HTTP_WORKER_SLEEP_THRESHOLD=3
)

run() {  # <scenario> <env...>
  local scenario=$1; shift
  env "$@" python3 "$here/bench.py" "$data" "$scenario" --stacks questdb --rate 20000 --seconds "$secs" 2>&1 | grep '^{'
}

for v in immediate period every1m none; do run live QDB_VIEW=$v; done
run live QDB_VIEW=immediate "${lowspin[@]}"
run live QDB_VIEW=period "${lowspin[@]}"
for v in immediate period; do run catchup QDB_VIEW=$v "${lowspin[@]}"; done
