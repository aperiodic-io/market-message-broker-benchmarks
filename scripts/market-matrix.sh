#!/usr/bin/env bash
# Open-loop SLA sweep and durable batching sweep. Results are separate from legacy tables.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scenario=${1:?usage: market-matrix.sh live|durable|fanout [systems...]}; shift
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
# A point's messages are generated once into CACHE_DIR and replayed by each of its repeats
# (identical input); drop_cache removes them before the next point (x10 is ~8 GB).
drop_cache() { find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb*' -delete; }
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
        point="live/$variant/$system${LIVE_TAG:-}-x$scale$(suffix "$r")"  # LIVE_TAG: a variant of the system
        if ! LABEL="$point" BATCH_LINGER=0 \
          "$root/scripts/run.sh" "$broker" -scale "$scale" -offset "${OFFSET:-9}" -warmup "${WARMUP:-1}" -minutes "${MINUTES:-1}" -consumers "${CONSUMERS:-2}" -drain 120s "${base_opts[@]}"; then
          echo "== run failed; continuing with the next point" >&2
          continue
        fi
        python3 "$root/scripts/sla-check.py" "$root/results/$point.json" "${SLA_MS:-10}" "${CLIENT_CORE_LIMIT:-}" | tee "$root/results/$point.sla.txt" || true
        done
        drop_cache
      done ;;
    durable)
      for linger in ${LINGERS:-1ms 5ms}; do
        for scale in ${SCALES:-1 2 5 10}; do
          for r in $(repeats); do
          if ! LABEL="durable/$variant/$system-$linger-x$scale$(suffix "$r")" BATCH_LINGER="$linger" \
            "$root/scripts/run.sh" "$broker" -scale "$scale" -offset "${OFFSET:-9}" -warmup "${WARMUP:-1}" -minutes "${MINUTES:-1}" -consumers "${CONSUMERS:-2}" -drain 120s "${base_opts[@]}"; then
            echo "== run failed; continuing with the next point" >&2
            continue
          fi
          done
          drop_cache
        done
      done ;;
    fanout)
      if [ "$system" = nats-core ]; then
        echo "== $system: no retained history for a late subscriber" >&2
        continue
      fi
      extra=()
      # Leader0: LEADER0_FANOUT_READ=poll (Consumer.Poll per stream with an idle backoff) or push
      # (Follow, and a Tail per stream from the start for the late reader); FANOUT_TAG names the variant
      if [ "$system" = leader0 ]; then extra=(-opt "read=${LEADER0_FANOUT_READ:-poll}"); fi
      for live in ${LIVE_CONSUMERS:-10 20}; do
        slow=$((live+1)); late=$((live+2))
        if ! LABEL="fanout/$variant/$system${FANOUT_TAG:-}-$live-control" BATCH_LINGER=0 \
          "$root/scripts/run.sh" "$broker" -scale "${SCALE:-1}" -offset "${OFFSET:-9}" \
          -warmup "${WARMUP:-1}" -minutes "${MINUTES:-1}" -consumers "$live" \
          -drain "${DRAIN:-120s}" "${base_opts[@]}" "${extra[@]}"; then
          echo "== run failed; continuing with the next point" >&2
          find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete; continue
        fi
        find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete
        if ! LABEL="fanout/$variant/$system${FANOUT_TAG:-}-$live" BATCH_LINGER=0 \
          "$root/scripts/run.sh" "$broker" -scale "${SCALE:-1}" -offset "${OFFSET:-9}" \
          -warmup "${WARMUP:-1}" -minutes "${MINUTES:-1}" -consumers "$late" \
          -slow-consumer "$slow" -slow-delay "${SLOW_DELAY:-1ms}" \
          -late-consumer "$late" -late-after "${LATE_AFTER:-90s}" -drain "${DRAIN:-120s}" "${base_opts[@]}" "${extra[@]}"; then
          echo "== run failed; continuing with the next point" >&2
          find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete; continue
        fi
        python3 "$root/scripts/fanout-report.py" "$root/results/fanout/$variant/$system${FANOUT_TAG:-}-$live.json" "${CLIENT_CORE_LIMIT:-}" "${SLA_MS:-10}" | tee "$root/results/fanout/$variant/$system${FANOUT_TAG:-}-$live.report.txt" || true
        find "$CACHE_DIR" -maxdepth 1 -type f -name 'v2-*.mdb' -delete
      done ;;
    *) echo "unknown scenario: $scenario" >&2; exit 2 ;;
  esac
done
