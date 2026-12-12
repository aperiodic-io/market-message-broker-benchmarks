# Leader0 on main at 1815d0d: the slow-`Follow` fix (#879), C4 perf work, SDK deadlines (2026-12-12)

> Rerun with Go client 9d0b065, which fixes publishing after a node failure:
> [LEADER0-1815d0d-9d0b065.md](LEADER0-1815d0d-9d0b065.md). The broker memory figures below predate the
> accounting fix described there.

This follows up [ba97e82](LEADER0-ba97e82.md) and aperiodic-io/darkfiber#841. Every Leader0 scenario was rerun
from 21:43 to 03:20 UTC with:

- **Image:** `ghcr.io/aperiodic-io/leader0@sha256:4a1dad4bc1a1eb125a67dd1308c76a6e686807db537853204c539d675d190830`
  (`sha-1815d0d258fd8f96aed827d649d931a6ad080555`, main after #909), pinned in `systems/leader0/compose.yaml`.
- **Client:** unchanged, `github.com/aperiodic-io/leader0/clients/go@db7b523`. Nothing in the Go client has changed
  since; the only client change on main is in Rust.
- **Nodes:** `serve … --threads 2`, as before.
- **Harness:** one pinned build, `harness.binary_sha256_16 = 120fe7394fa37113` (revision fe1cb25). It differs from
  ba97e82's only by adding `-opt poll=per-subscriber` (below).
- **Unchanged:** host, CPU layout (brokers 0-5, two cores per node; client 6-13), 200 µs between nodes,
  `flush_delay_ms` 100, 256 MiB segments, batching policy v3, three runs per live/durable point and per saturation,
  no window cap.

**Delivery:** no run lost, duplicated or reordered a message per writer, and no publish failed. The exceptions
are the slow fanout reader (which by design falls behind) and the `Follow` failover run below.

## Summary, in order of impact

1. **Fixed: a slow push (`Follow`) subscriber no longer sets the pace for the live ones** (#879, darkfiber#841).
   - json-split, 10 live beside a slow and a late reader: live p99 5,558 → **15.3 ms**; 20 live: 6,615 → **16.1 ms**.
   - binary-unified: 157,811 → **85 ms** (10 live) and 148,374 → **67 ms** (20 live), with nothing left undelivered
     (20.7M and 37.4M before). The late `Tail` reader receives everything.
   - Slow reader only, 10 live: 5.3 s → **11.7 ms**.
2. **Left: brief stalls under push.** With the slow `Follow` subscriber, the live subscribers stall for 50–170 ms
   about every 10–15 s. Polling, or push without the slow reader, shows none (details below). That is why binary-unified
   push is 67–85 ms against 6.3–8.5 ms polling.
3. **Publishing still collapses after a node failure with the pinned client, and the fix is in the next one**
   (darkfiber#902). With db7b523, ack p99 is 243 s, as at ba97e82, with nothing lost. The public client 9d0b065
   (synced after #912) brings it back to **2.37 s**, on schedule and with nothing lost (a diagnostic run; the
   headline keeps db7b523).
4. **Still open: a `Follow` ends when any one of its nodes goes, and has no position.** 5.5M per subscriber not
   delivered; `Tail` recovers with nothing missing.
5. **Saturation is about 7% below the ba97e82 run, but not because of the image.** An interleaved A/B on the same
   host straight after (three runs of each image) gives the same: ba97e82 1,376k–1,392k, 1815d0d 1,385k–1,387k msg/s,
   at the same 2.33–2.35 µs broker CPU per message. The host is slower today than on 2026-12-11.

Everything else is within run-to-run noise of ba97e82: live, durable, threads, fanout with polling, the late
reader, the linger analysis and client CPU (the client is the same build).

## Medians of three runs, e2e p99 (ms), ba97e82 → 1815d0d

| | x1 | x2 | x5 | x10 |
|---|---:|---:|---:|---:|
| live json-split | 3.7 → **3.7** | 4.1 → **4.3** | 6.6 → **6.2** | 29.4 → 29.2 |
| live binary-unified | 3.6 → **3.7** | 3.2 → **3.0** | 3.7 → **3.3** | 5.8 → **5.8** |
| durable 1 ms json-split | 3.8 → **3.4** | 4.4 → **4.2** | 7.6 → **7.2** | 29.7 → 30.1 |
| durable 5 ms json-split | 6.4 → **6.2** | 6.4 → **6.3** | 8.2 → **7.5** | 27.2 → 24.3 |
| durable 1 ms binary-unified | 3.4 → **3.2** | 3.4 → **3.5** | 3.7 → **4.0** | 6.2 → **5.3** |
| durable 5 ms binary-unified | 6.5 → **6.4** | 6.5 → **6.5** | 6.9 → **6.9** | 8.3 → **8.1** |

- **Bold** is under 10 ms.
- **Ranges** (min–max) for 1815d0d: live json-split 3.5–4.1, 4.2–4.8, 6.2–6.4, 27.0–30.7; live binary-unified
  3.5–3.9, 2.9–3.0, 3.2–3.7, 5.1–6.2.
- json-split x10 is still about 29 ms.

## Threads per node, live json-split (median of three, e2e p99 ms)

| | ba97e82 x5 | 1815d0d x5 | ba97e82 x10 | 1815d0d x10 |
|---|---:|---:|---:|---:|
| `--threads 2` (the headline) | 6.6 | **6.2** (6.2–6.4) | 29.4 | 29.2 (27.0–30.7) |
| `--threads 1` | 8.2 | **8.6** (7.9–8.6) | 39.6 | 36.1 (35.5–37.2) |
| `--runtime current-thread` (Leader0's default) | 7.2 | **6.4** (6.2–6.9) | 34.7 | 33.3 (33.1–33.6) |

Two threads still help most at x10 (12–19% under the one-thread runtimes).

## Other scenarios

| Scenario | ba97e82 | 1815d0d |
|---|---|---|
| replay-1x (18 min, one run) | p99 9.4 ms, p99.9 16.4, max 44 | p99 10.2 ms, p99.9 18.9, max 54 |
| saturate (8 publishers, 200k in flight) | 1,421k–1,460k msg/s; broker 2.14–2.20 µs CPU/msg | 1,313k–1,360k msg/s; broker 2.35–2.44 µs CPU/msg |
| saturate-dedup | 827k–838k unique msg/s | 777k–815k unique msg/s; every event once, in order per publisher |
| failover, `Tail` subscribers (`read=tail`, headline) | nothing missing; p99 238 s, ack p99 241 s | nothing missing; p99 241 s, ack p99 243 s |
| failover, `Follow` subscribers | every `Follow` ended at the kill: 5.5M per subscriber not delivered | the same: 5,528,217 per subscriber |
| kafka-analysis replay, 1 ms linger | p99 3.63 ms | p99 3.91 ms |
| kafka-analysis replay, 5 ms linger | p99 6.25 ms | p99 6.28 ms |

**Saturation A/B** (`results/diagnostics/saturate-ab-1815d0d/`, 03:45–04:22 UTC, same pinned harness, `--threads 2`,
images alternated):

| Run | ba97e82 image | 1815d0d image |
|---|---:|---:|
| 1 | 1,392k msg/s, 2.33 µs/msg | 1,387k, 2.34 |
| 2 | 1,384k, 2.35 | 1,385k, 2.34 |
| 3 | 1,376k, 2.35 | 1,385k, 2.33 |

Nothing lost or failed in any of them. The main saturation runs (22:01–22:20, 1,313k–1,360k) and dedup (−4%) fall
in the same host drift; the replay and kafka-analysis differences (single runs, +0.3–0.8 ms) are of the same order.

**Harness floor** (no broker, same pinned harness, rerun after the Leader0 runs): saturation **1,446k msg/s**
(was 1,313k with the harness before the optimizations, 2026-12-08), client 3.4 cores busiest 10 s; replay p99 0.32 ms,
unchanged.

**Dedup order:** per publisher, nothing reordered. Across the two publishers, 14.3–15.1M deliveries per run
(about 6%) were out of order, as at ba97e82; Leader0 doesn't promise an order across writers.

## Fanout: 10 or 20 live subscribers, plus one slow (1 ms per event) and one late (from the start, at 90 s)

Each cell is the live subscribers' p99 (ms). "Poll" is `Consumer.Poll` with a 100 µs–1 ms backoff, one goroutine
per stream. "Push" is `Follow.Next` for live and slow subscribers, and `Tail.Next` from the start for the late one.

| | ba97e82 poll, control | ba97e82 poll, slow + late | 1815d0d poll, control | 1815d0d poll, slow + late | ba97e82 push, control | ba97e82 push, slow + late | 1815d0d push, control | 1815d0d push, slow + late |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| json-split, 10 live | 11.3 | 17.3 | 11.9 | 16.7 | 4.5 | 5,558 | **4.3** | 15.3 |
| json-split, 20 live | 19.9 | 36.1 | 19.8 | 37.9 | 6.5 | 6,615 | **6.4** | 16.1 |
| binary-unified, 10 live | 5.9 | **6.8** | **5.5** | **6.3** | **4.2** | 157,811 ⚠ | **5.2** | 85.2 |
| binary-unified, 20 live | **8.0** | **8.8** | **8.3** | **8.5** | **5.0** | 148,374 ⚠ | **5.0** | 67.3 |

- **Every 1815d0d run:** the live subscribers and the late reader received all 3,914,828 events, none duplicated or
  reordered. ⚠ marks the ba97e82 runs that left 20–37M undelivered.
- **The stalls under push:** with the slow `Follow` reader present, the live p99 per second is under 10 ms most of
  the time but jumps to 50–170 ms for a second about every 10–15 s, from 50–70 s in
  (binary-unified 10 live: t = 69, 79, 87–88, 96, 100, 108, 115 s), 4–10 seconds per run. The same seconds show
  `recv` dipping and then catching up. The push controls have one such second between them (74 ms); the poll runs
  have none, apart from three seconds (58–102 ms) as the late reader starts in json-split 20 live.
- **json-split, push beats poll** with a slow reader (15–16 against 17–38 ms): the poll backoff costs more than the stalls.
  **binary-unified, poll wins** (6–9 against 67–85 ms): one stream means every live subscriber shares the stalls.

### Slow reader only (json-split, 10 live, no late reader)

As Leader0 pointed out, the driver's slow-subscriber handler under push runs **one goroutine for all 3 streams**,
but under poll **one per stream**, so the slow poll reader gets about 3× the time. `-opt poll=per-subscriber`
(new) polls all of a subscriber's streams from one goroutine, to compare like with like:

| Read mode (`fanout/json-split/leader0-*-slow-only-10`) | live p99 | slow reader received | live seconds over 50 ms |
|---|---:|---:|---:|
| push (`Follow`), ba97e82 | 5,300 | – | – |
| push (`Follow`), 1815d0d | 11.7 | 220,056 | 7 (51–74 ms) |
| poll, one goroutine per stream | 11.9 | 572,059 | 0 |
| poll, one goroutine per subscriber | **9.2** | 222,128 | 0 |

- With the same slow-reader pace (220k against 222k events), push and poll now get the same work done; the
  remaining difference is the push stalls.

## Failover

`scripts/failover-test.sh leader0 leader0-0`, kill about 87 s into a 3-minute run:

- **`read=tail` (headline):** nothing missing, but ack p99 243 s and e2e p99 241 s. Publishing slows to about 17k msg/s
  after the kill, as at ba97e82. The Go client is the same db7b523 build, so darkfiber#902 still applies.
- **Diagnostic with the public client 9d0b065** (`results/diagnostics/failover-1815d0d-client-9d0b065/`, harness
  `78e952393af49b1d`, the same build with only the client changed): ack and e2e p99 **2.37 s**, publishing on schedule
  (43–72k msg/s) after the kill, nothing missing, duplicated or reordered. #912 fixes it.
  - The median returns to 1–3 ms at once, but the p99 stays at 1.8–2.9 s in each of the 93 seconds after the kill;
    in 13 of them most messages take about 1.5 s. 691158c with client 4d76075 did the same (23 such seconds), so
    some appends keep paying a fixed delay while the node is down. Reported on darkfiber#902.
- **Default `Follow`:** both subscribers' `Follow` ended at the kill (`connection closed: EOF`);
  5,528,217 events each were not delivered.

## Client CPU and profile

The client is the same build, and so is its cost: live client cores are within 0.04 of ba97e82 at every point
(json-split 2.05/2.33/2.75/2.71, binary-unified 1.49/1.67/1.96/2.33). The profile at live x5 json-split
(`results/raw/profile/leader0-1815d0d-x5.cpu.prof`, 2.76 cores) has the same shape: `readLoop` 24.4%,
`runtime.schedule` 21.9%, `writeLoop` 11.8%, `gate.send.func2` 3.3%. The suggestions in
[the ba97e82 write-up](LEADER0-ba97e82.md#client-cpu-live-average-cores-over-the-run-691158c--ba97e82) stand.

## Changes to the benchmark

- **Pinned versions:** image pinned by digest to 1815d0d; client unchanged.
- **Driver:** `-opt poll=per-subscriber` polls a subscriber's streams from one goroutine, for comparing a slow
  reader under poll and push.
- **`market-matrix.sh`:** unchanged; the slow-only diagnostics use the existing `FANOUT_TAG`.
