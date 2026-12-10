#!/usr/bin/env bash
# Open-loop SLA sweep and durable batching sweep. Results are separate from legacy tables.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scenario=${1:?usage: market-matrix.sh live|unbatched|durable|fanout [systems...]}; shift
systems=("$@")
[ ${#systems[@]} -gt 0 ] || systems=(leader0 kafka kafka-leader redpanda nats nats-core pulsar rabbitmq iggy valkey questdb)
# Dedicated client CPUs; broker nodes still share the broker CPU set on this one VM.
export BROKER_CPUS=${BROKER_CPUS:-0-5} BENCH_CPUS=${BENCH_CPUS:-6-13}
export BATCH_BYTES=${BATCH_BYTES:-1048576}
export PIN_THREE_NODES=${PIN_THREE_NODES:-1} NETEM_US=${NETEM_US:-200}
export MIN_FREE_GIB=${MIN_FREE_GIB:-15}
# Generated cache files can be many GiB at high scale. Keep this invocation's
# deterministic inputs in its own scratch directory, then discard between runs.
mkdir -p "$root/.cache"
export CACHE_DIR
CACHE_DIR=$(mktemp -d "$root/.cache/market-matrix.XXXXXX")
trap 'rm -rf "$CACHE_DIR"' EXIT
# REPEATS (default 1) runs each live and durable point that many times, labelled -r1, -r2, ...
repeats() { seq 1 "${REPEATS:-1}"; }
suffix() { [ "${REPEATS:-1}" -gt 1 ] && echo "-r$1" || true; }
layout=split
[ "${UNIFIED:-0}" != 1 ] || layout=unified
variant="${PAYLOAD:-json}-$layout"
for system in "${systems[@]}"; do
  broker=$system
  unset DRIVER || true
  if [ "$system" = nats-core ]; then broker=nats; export DRIVER=nats-core; fi
  base_opts=(-payload "${PAYLOAD:-json}")
  if [ "${UNIFIED:-0}" = 1 ]; then base_opts+=(-unified); fi
  if [ "$system" = kafka-leader ]; then broker=kafka; base_opts+=(-opt acks=leader); fi
  if [ "$system" = questdb ] && { [ "${PAYLOAD:-json}" = binary ] || [ "${UNIFIED:-0}" = 1 ]; }; then
    echo "== $system: binary and unified broker topics are unsupported" >&2
    continue
  fi
  case "$scenario" in
    live)
      for scale in ${SCALES:-1 2 5 10}; do
        for r in $(repeats); do
        point="live/$variant/$system-x$scale$(suffix "$r")"
        if ! LABEL="$point" BATCH_LINGER=0 \
          "$root/scripts/run.sh" "$broker" -scale "$scale" -offset "${OFFSET:-9}" -warmup "${WARMUP:-1}" -minutes "${MINUTES:-1}" -consumers "${CONSUMERS:-2}" -drain 120s "${base_opts[@]}"; then
          echo "== run failed; continuing with the next point" >&2
          find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete; continue
        fi
        python3 "$root/scripts/sla-check.py" "$root/results/$point.json" "${SLA_MS:-10}" "${CLIENT_CORE_LIMIT:-}" | tee "$root/results/$point.sla.txt" || true
        find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete
        done
      done ;;
    unbatched)
      # No linger and no coalescing: each message goes to the SDK as its own
      # batch (batch_records=1) as soon as it is produced; franz-go honours this
      # through the vendored fork. batch_stats logs records per batch to confirm
      # it. NATS publishes and acknowledges each message but ignores these options.
      # Stop raising the rate once a point is saturated (p99 above STOP_P99_MS,
      # default 1 s) or fails to finish: higher rates only add backlog. Existing
      # results at this policy are reused unless FORCE=1.
      for scale in ${SCALES:-1 2 5 10}; do
        out="$root/results/unbatched/$variant/$system-x$scale"
        if [ -n "${FORCE:-}" ] || ! python3 "$root/scripts/check-batching.py" "$out.json" 0s "${BATCH_BYTES}" 1; then
          if ! LABEL="unbatched/$variant/$system-x$scale" BATCH_LINGER=0 BATCH_RECORDS=1 OPTS="${OPTS:-} -opt batch_stats=true" \
            "$root/scripts/run.sh" "$broker" -scale "$scale" -offset "${OFFSET:-9}" -warmup "${WARMUP:-1}" -minutes "${MINUTES:-1}" -consumers "${CONSUMERS:-2}" -drain 120s "${base_opts[@]}"; then
            echo "== $system x$scale did not finish; skipping higher rates" >&2
            echo "x$scale did not finish (timeout or error); higher rates skipped" > "$out.sla.txt"
            find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete; break
          fi
        fi
        python3 "$root/scripts/sla-check.py" "$out.json" "${SLA_MS:-10}" "${CLIENT_CORE_LIMIT:-}" | tee "$out.sla.txt" || true
        find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete
        if python3 -c 'import json,sys; sys.exit(0 if json.load(open(sys.argv[1]))["e2e"]["p99_ms"] > float(sys.argv[2]) else 1)' "$out.json" "${STOP_P99_MS:-1000}"; then
          echo "== $system saturated at x$scale (p99 above ${STOP_P99_MS:-1000} ms); skipping higher rates" >&2
          break
        fi
      done ;;
    durable)
      for linger in ${LINGERS:-1ms 5ms}; do
        for scale in ${SCALES:-1 2 5 10}; do
          for r in $(repeats); do
          if ! LABEL="durable/$variant/$system-$linger-x$scale$(suffix "$r")" BATCH_LINGER="$linger" \
            "$root/scripts/run.sh" "$broker" -scale "$scale" -offset "${OFFSET:-9}" -warmup "${WARMUP:-1}" -minutes "${MINUTES:-1}" -consumers "${CONSUMERS:-2}" -drain 120s "${base_opts[@]}"; then
            echo "== run failed; continuing with the next point" >&2
            find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete; continue
          fi
          find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete
          done
        done
      done ;;
    fanout)
      if [ "$system" = nats-core ]; then
        echo "== $system: no retained history for a late subscriber" >&2
        continue
      fi
      extra=()
      if [ "$system" = leader0 ]; then extra=(-opt read=poll); fi
      for live in ${LIVE_CONSUMERS:-10 20}; do
        slow=$((live+1)); late=$((live+2))
        if ! LABEL="fanout/$variant/$system-$live-control" BATCH_LINGER=0 \
          "$root/scripts/run.sh" "$broker" -scale "${SCALE:-1}" -offset "${OFFSET:-9}" \
          -warmup "${WARMUP:-1}" -minutes "${MINUTES:-1}" -consumers "$live" \
          -drain "${DRAIN:-120s}" "${base_opts[@]}" "${extra[@]}"; then
          echo "== run failed; continuing with the next point" >&2
          find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete; continue
        fi
        find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete
        if ! LABEL="fanout/$variant/$system-$live" BATCH_LINGER=0 \
          "$root/scripts/run.sh" "$broker" -scale "${SCALE:-1}" -offset "${OFFSET:-9}" \
          -warmup "${WARMUP:-1}" -minutes "${MINUTES:-1}" -consumers "$late" \
          -slow-consumer "$slow" -slow-delay "${SLOW_DELAY:-1ms}" \
          -late-consumer "$late" -late-after "${LATE_AFTER:-90s}" -drain "${DRAIN:-120s}" "${base_opts[@]}" "${extra[@]}"; then
          echo "== run failed; continuing with the next point" >&2
          find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete; continue
        fi
        python3 "$root/scripts/fanout-report.py" "$root/results/fanout/$variant/$system-$live.json" "${CLIENT_CORE_LIMIT:-}" "${SLA_MS:-10}" | tee "$root/results/fanout/$variant/$system-$live.report.txt" || true
        find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete
      done ;;
    *) echo "unknown scenario: $scenario" >&2; exit 2 ;;
  esac
done
