# Fibre remeasured on main at 3d5c518f (2026-12-09)

Every Fibre scenario was rerun after aperiodic-io/darkfiber#749, the last change on the
append path, was merged as 3d5c518f. The product has since been renamed darkfiber → neofiber
→ leader0, and its image is published as
`ghcr.io/aperiodic-io/leader0@sha256:1c19cbb7705cfd17808585957441776c847155eab3519e6dae0d23bd75885bcb`
(`sha-3d5c518f43719852f364c063141b414a773da691`). `systems/fibre/compose.yaml` now pins that
image. The node takes the same `serve` command line and `cluster.json` as before. The earlier
results came from `ghcr.io/aperiodic-io/precog@sha256:64f26bfd…` (main at aaf195e); git
history holds them.

Every run used the same settings as the earlier ones: brokers pinned two CPUs each (0-5),
client on 6-13, 200 µs one-way delay between brokers, batching policy v3 (linger 0 unless
stated, 1 MiB / 4096 records). Each result JSON now records `broker_images`.
`scripts/run.sh` writes that field from `docker inspect`, and all of these runs show the
leader0 digest.

"Defects" is the number of missing, duplicated and reordered messages, summed over
subscribers. In the fanout "+slow+late" rows nearly all of them are messages the slow
subscriber (1 ms per message) had not reached when the drain ended. The live and late
subscribers had none, as before. In the saturate-dedup rows they are reordered deliveries
across channels. This fault was already in aaf195e at the same rate (about 0.3% of
deliveries; nothing missing or duplicated). See the open items below.

| Scenario | aaf195e (precog image) | 3d5c518f (leader0 image) |
|---|---|---|
| replay-1x | p99 20.5 ms, defects 0 | p99 18.2 ms, defects 0 |
| saturate r1 | 560k msg/s, p99 529.4 ms, defects 0 | 668k msg/s, p99 561.7 ms, defects 0 |
| saturate r2 | 570k msg/s, p99 513.8 ms, defects 0 | 699k msg/s, p99 532.0 ms, defects 0 |
| saturate r3 | 573k msg/s, p99 515.6 ms, defects 0 | 684k msg/s, p99 542.7 ms, defects 0 |
| saturate-dedup r1 | 1066k msg/s, p99 272.1 ms, defects 1128482 | 1050k msg/s, p99 270.6 ms, defects 1070004 |
| saturate-dedup r2 | 1097k msg/s, p99 272.1 ms, defects 1318780 | 1058k msg/s, p99 267.5 ms, defects 1213826 |
| saturate-dedup r3 | 1093k msg/s, p99 286.0 ms, defects 1266480 | 1075k msg/s, p99 260.2 ms, defects 1144436 |
| live json-split x1 | p99 5.9 ms, defects 0 | p99 7.2 ms, defects 0 |
| live json-split x2 | p99 7.7 ms, defects 0 | p99 8.7 ms, defects 0 |
| live json-split x5 | p99 20.9 ms, defects 0 | p99 16.7 ms, defects 0 |
| live json-split x10 | p99 162.9 ms, defects 0 | p99 115.6 ms, defects 0 |
| durable json-split 1ms x1 | p99 3.1 ms, defects 0 | p99 4.0 ms, defects 0 |
| durable json-split 1ms x2 | p99 3.4 ms, defects 0 | p99 5.7 ms, defects 0 |
| durable json-split 1ms x5 | p99 12.9 ms, defects 0 | p99 9.1 ms, defects 0 |
| durable json-split 1ms x10 | p99 137.1 ms, defects 0 | p99 100.4 ms, defects 0 |
| durable json-split 5ms x1 | p99 6.1 ms, defects 0 | p99 6.3 ms, defects 0 |
| durable json-split 5ms x2 | p99 6.5 ms, defects 0 | p99 6.7 ms, defects 0 |
| durable json-split 5ms x5 | p99 10.2 ms, defects 0 | p99 9.4 ms, defects 0 |
| durable json-split 5ms x10 | p99 132.4 ms, defects 0 | p99 69.6 ms, defects 0 |
| fanout json-split 10 live (control) | p99 12.7 ms, defects 0 | p99 13.8 ms, defects 0 |
| fanout json-split 10 +slow+late | p99 337.2 ms, defects 3356096 | p99 242.4 ms, defects 3359852 |
| fanout json-split 20 live (control) | p99 21.5 ms, defects 0 | p99 26.8 ms, defects 0 |
| fanout json-split 20 +slow+late | p99 171.9 ms, defects 3356599 | p99 235.9 ms, defects 3364630 |
| unbatched json-split x1 | p99 102891.5 ms, defects 0 | p99 126484.5 ms, defects 0 |
| live binary-unified x1 | p99 7.4 ms, defects 0 | p99 7.7 ms, defects 0 |
| live binary-unified x2 | p99 8.6 ms, defects 0 | p99 8.1 ms, defects 0 |
| live binary-unified x5 | p99 9.9 ms, defects 0 | p99 8.0 ms, defects 0 |
| live binary-unified x10 | p99 24.1 ms, defects 0 | p99 10.1 ms, defects 0 |
| durable binary-unified 1ms x1 | p99 3.6 ms, defects 0 | p99 3.7 ms, defects 0 |
| durable binary-unified 1ms x2 | p99 3.7 ms, defects 0 | p99 3.5 ms, defects 0 |
| durable binary-unified 1ms x5 | p99 3.7 ms, defects 0 | p99 4.6 ms, defects 0 |
| durable binary-unified 1ms x10 | p99 13.8 ms, defects 0 | p99 13.9 ms, defects 0 |
| durable binary-unified 5ms x1 | p99 6.5 ms, defects 0 | p99 6.6 ms, defects 0 |
| durable binary-unified 5ms x2 | p99 6.7 ms, defects 0 | p99 6.9 ms, defects 0 |
| durable binary-unified 5ms x5 | p99 7.2 ms, defects 0 | p99 7.7 ms, defects 0 |
| durable binary-unified 5ms x10 | p99 27.8 ms, defects 0 | p99 10.5 ms, defects 0 |
| fanout binary-unified 10 live (control) | p99 7.6 ms, defects 0 | p99 8.1 ms, defects 0 |
| fanout binary-unified 10 +slow+late | p99 310.0 ms, defects 3711634 | p99 443.4 ms, defects 3714768 |
| fanout binary-unified 20 live (control) | p99 17.1 ms, defects 0 | p99 10.7 ms, defects 0 |
| fanout binary-unified 20 +slow+late | p99 313.9 ms, defects 3697080 | p99 311.8 ms, defects 3696452 |
| unbatched binary-unified x1 | p99 117833.7 ms, defects 0 | p99 127860.7 ms, defects 0 |
| failover (kill fibre-0) | p99 56.0 ms, defects 0 | p99 53.3 ms, defects 0 |
| replay window, linger 1ms | p99 10.4 ms, defects 0 | p99 3.8 ms, defects 0 |
| replay window, linger 5ms | p99 10.1 ms, defects 0 | p99 6.1 ms, defects 0 |

The fanout rows show the live subscribers' p99. The "replay window" rows rerun the Fibre half
of `scripts/kafka-analysis.sh`. The old results there predate the normalized batching
options, so that comparison is not like for like.

## What changed

- **Throughput at saturation is up about 20%.** Closed-loop throughput rose from 560–573k to
  668–699k msg/s. p99 in that test is bounded by the 200k-message in-flight limit and stayed
  around 0.5 s. The deduplicated saturation is unchanged (1.05–1.07M acked/s).
- **High open-loop rates are better.** At x10, live json-split p99 fell from 163 to 116 ms and
  live binary-unified from 24.1 to 10.1 ms. At 5 ms linger, durable x10 fell from 132 to
  70 ms (json-split) and from 27.8 to 10.5 ms (binary-unified). The x5 json-split points
  improved by 1–4 ms.
- **Low json-split rates are slightly worse.** Live x1 went from 5.9 to 7.2 ms and x2 from
  7.7 to 8.7 ms. Durable at 1 ms linger went from 3.1 to 4.0 ms (x1) and from 3.4 to
  5.7 ms (x2). Binary-unified at the same rates is within ±0.3 ms. These are single runs of
  one minute each, and run-to-run spread at this size has not been measured. Treat a 1–2 ms
  difference as within the noise until it is repeated.
- **Unchanged:** the replay-1x p99 (18.2 ms, was 20.5) and failover (kill fibre-0: no loss,
  duplication or reordering, no empty second; the worst one-minute p99.9 fell from 205 to
  90 ms). Unbatched still saturates at x1 at about 16k single-record batches/s (p99 about
  2 minutes, no defects). The binary-unified unbatched x2 result came from aaf195e and was
  removed, because the sweep now stops at the first saturated point.

## Open

- saturate-dedup still fails `check-integrity.py` on cross-channel order (reordered ≈0.3%,
  not new).
- Single runs only, apart from saturate. Repeat the low-rate json-split points before reading
  the 1–2 ms regressions as real.
