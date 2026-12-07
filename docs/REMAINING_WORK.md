# Remaining benchmark work

Status as of December 7, 2026: PR #4 contains the code, completed matrix
results, resource samples, failure evidence, and the six strict duplicate-feed
stress runs. No benchmark is currently running. Do not treat the PR as a
completed benchmark report until the work below is finished.

## What is complete

- JSON/split and binary/unified live rate sweeps were attempted for all
  supported systems, including Fibre/Precog. QuestDB is a single-copy storage
  baseline and does not support binary/unified mode.
- The JSON/split durable sweep produced 88 points; the binary/unified sweep
  produced 80. The resource and integrity gates accepted 60 points in each
  sweep, without implying those points met an SLA.
- Slow/late fan-out runs and matching controls were attempted for the supported
  systems. All 18 completed binary/unified cases either failed their gate or
  exceeded the client CPU budget. In JSON/split mode, QuestDB's 20-live case
  failed twice while connecting the late subscriber; both logs are preserved.
  Core NATS cannot provide retained history and is excluded from late joins.
- All six unified binary duplicate-feed stress runs failed the strict integrity
  gate. Fibre reordered 564,241–659,390 events per subscriber. JetStream left
  272,478–3,912,090 deliveries missing per subscriber after drain and recorded
  four reordered events in one run. See `results/saturate-dedup/`.
- Node-kill attempts were made for eight systems. Fibre, Kafka and Redpanda
  recorded no delivery defects; Pulsar, RabbitMQ and Iggy had failed sends;
  JetStream's first attempt stalled, and its bounded-timeout retry had failed
  sends and missing deliveries; Valkey stopped making subscriber progress.
  The selected nodes' leadership was not verified, so none of these attempts
  measures a verified leader-election duration.
- The full 3-minute warm-up / 15-minute measured JSON/split replay completed
  for the null harness, Fibre, Kafka and Redpanda. Their result JSON and
  resource samples are committed. The other six replays did not complete.

## Resume safely

1. Recheck free disk and activity by other workloads. The last cleanup left
   approximately 25 GiB free on a shared filesystem; another active workload
   was using `/root/.cache/precog/mutants-target`, so do not delete it or
   unrelated Docker volumes. Preserve `.cache/messages/v2-json-*-w3-m15-*`:
   it is the deterministic input for the remaining full replays. The disk
   guard stopped JetStream, Pulsar and RabbitMQ replays; Iggy, Valkey and
   QuestDB were rejected by the 15 GiB preflight. All 28 saturation attempts
   were also rejected by preflight. Those attempts produced no valid new
   results, and old files with the same names remain historical.
2. Obtain enough free capacity for each run, including cache, replicated logs,
   images and a reserve. Set retention **before** starting each broker and
   record the setting; never change retention during a measured run. For a
   bounded JetStream retry, investigate `-opt max_bytes=134217728` per stream
   (18 streams, three replicas), and verify that it retains enough history for
   the consumers. This is a proposed setting, not a validated guarantee of
   enough disk or lossless delivery. Pre-size Pulsar and RabbitMQ storage too;
   their previous attempts hit the guard. If space remains insufficient, keep
   the run failed rather than reporting an incomplete result.
3. Rerun the six missing full replays with the same CPU isolation and network
   settings as the completed runs. For example, after confirming capacity:

   ```sh
   export MIN_FREE_GIB=15 NETEM_US=200 PIN_THREE_NODES=1
   export BROKER_CPUS=0-5 BENCH_CPUS=6-13 SKIP_SUMMARY=1 FORCE=1
   OPTS='-opt max_bytes=134217728' scripts/run-all.sh replay-1x nats
   scripts/run-all.sh replay-1x pulsar rabbitmq iggy valkey questdb
   ```

   The JetStream retention override is applied before setup and is recorded in
   the result. Inspect send failures, every subscriber's missing, duplicate,
   reordered and malformed counts, and client CPU before accepting any point.
   If a run fails, preserve its log and retry only after correcting the cause.
4. Rerun all 28 legacy closed-loop saturation points, including the null
   harness and all nine systems, using the same isolation and the documented
   preconfigured retention limits:

   ```sh
   RUN_TIMEOUT=900 scripts/run-all.sh saturate
   ```

   The exported settings above keep the old summary untouched during partial
   runs. This 200,000-in-flight stress test is not a market-data SLA. Do not
   combine its results with the open-loop live or durable profiles.
5. Improve and rerun failure injection where needed. Establish the selected
   node's leadership or quorum role for each system, measure the actual
   leadership transition or explicitly report it as unavailable, and report
   the p99.9 spike and loss/order checks. The present one-second empty-delivery
   count is only an observation, not an election timer. Investigate Valkey's
   stopped subscriber and QuestDB's repeated late-connection failure. For a
   JetStream retry, `-opt publish_timeout=30s` bounds async acknowledgements
   but uses SDK per-publish timers and may change throughput; report that
   setting and do not treat timed-out sends as confirmed losses.
6. Review the partial results and run-to-run configuration, repeat invalid or
   failed points where feasible, and compare fan-out runs against their matching
   controls. Subscriber zero still uses a global recorder mutex for timeline
   statistics; Iggy, Valkey and QuestDB still have synchronous batches per
   lane, and Iggy's SDK routing after entry-node selection needs verification.
   Resolve or clearly retain those limitations before drawing rankings.
7. Once all required results are present, regenerate the current tables and
   charts with the actual CPU budgets and retention settings, keep the old
   1 ms / 64 KiB tables clearly historical, run `go test -race ./...`,
   `go vet ./...`, `python3 scripts/test_report.py`, shell syntax checks and
   `git diff --check`, then commit the remaining results and update PR #4.

Do not silently count the prior disk-guard terminations, preflight rejections,
or the two stalled node-kill attempts as successful measurements. Compressed
verbose QuestDB logs and Python caches are local generated files; the result
JSON, resource samples, concise failure evidence and smoke probes are in git.
