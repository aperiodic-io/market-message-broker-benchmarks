#!/usr/bin/env bash
# Leader0 push fanout on the image with darkfiber#926 (185ec57), client 9d0b065: does a slow Follow still stall the live ones?
cd /root/market-message-broker-benchmarks
S=/tmp/claude-0/s/022547348610/scratchpad
st=$S/push-185ec57-status.txt; : > "$st"
log() { echo "$(date -u +%T) $*" >> "$st"; }
export LEADER0_IMAGE=ghcr.io/aperiodic-io/leader0@sha256:58888988f53d7ca900e7cd21a0b4e88660b97ab36f5a5e88b17b5310fa2628fd
export MDBENCH_BIN=$S/mdbench-l0-9d0b065
export BROKER_CPUS=0-5 BENCH_CPUS=6-13 PIN_THREE_NODES=1 NETEM_US=200 MIN_FREE_GIB=8 FORCE=1 SKIP_SUMMARY=1
mkdir -p results/logs
foreign() { docker stats --no-stream --format '{{.Name}} {{.CPUPerc}}' | grep -Ev '^(leader0-|mdbench)' | awk '{gsub("%","",$2); s+=$2} END {printf "%d", s}'; }
quiet() { while [ "$(foreign)" -gt 40 ]; do log "wait: foreign CPU $(foreign)%"; sleep 60; done; }
step() { local name=$1; shift; quiet; log "start $name load=$(cut -d' ' -f1 /proc/loadavg) foreign=$(foreign)%"; "$@" > "results/logs/leader0-185ec57-$name.log" 2>&1; log "done $name exit=$? load=$(cut -d' ' -f1 /proc/loadavg) foreign=$(foreign)%"; }
log "image $LEADER0_IMAGE harness $(sha256sum $MDBENCH_BIN | cut -c1-16)"
for v in "PAYLOAD=json UNIFIED=0" "PAYLOAD=binary UNIFIED=1"; do
  step "fanout-push-${v// /-}" env $v LEADER0_FANOUT_READ=push FANOUT_TAG=-push-185ec57 scripts/market-matrix.sh fanout leader0
done
step fanout-push-slow-only env CACHE_DIR=$PWD/.cache/l0-fan LABEL=fanout/json-split/leader0-push-185ec57-slow-only-10 BATCH_LINGER=0 scripts/run.sh leader0 -scale 1 -offset 9 -warmup 1 -minutes 1 -consumers 11 -slow-consumer 11 -slow-delay 1ms -drain 120s -payload json -opt read=push
rm -rf .cache/l0-fan
log "ALL DONE"
