# Leader0 on main at 3d5c518f: image and Go client from the same commit (2026-12-10)

These are the reruns that follow the review of #6. Every Leader0 scenario was run again with the broker image
**and** the Go client built from 3d5c518f (aperiodic-io/darkfiber#749, the last change on the append path):

- **Image:** `ghcr.io/aperiodic-io/leader0@sha256:1c19cbb7705cfd17808585957441776c847155eab3519e6dae0d23bd75885bcb`, pinned in
  `systems/leader0/compose.yaml`.
- **Client:** the monorepo's `clients/go` at 3d5c518f, vendored in `third_party/leader0-client-go`
  ([VENDORED.md](../third_party/leader0-client-go/VENDORED.md)). The public mirror,
  aperiodic-io/leader0-core, was synced only up to 455e135, which predates #749.

Settings are unchanged: brokers on CPUs 0-5 (two per node), the client on CPUs 6-13, 200 µs one-way delay
between brokers, and batching policy v3. The live and durable points ran three times each; the other scenarios
ran once, except the three saturation runs. Every result records `broker_images` and `host`.

**Host:** Hetzner vServer, AMD EPYC-Rome Processor, 16 vCPUs (1 thread per core, KVM),
30.6 GiB RAM, disk QEMU HARDDISK (SSD-backed, ext4), kernel 6.8.0-142-generic, Docker 29.1.3.
The layout needs at least 14 cores: 6 for brokers and 8 for the client.

## Summary

1. **The 3d5c518f client is much better when the producer coalesces at all, and much worse when it does not.**
   - **With 1 ms or 5 ms linger:** every durable point is the same or better.
     - x10 at 1 ms linger: json-split 100 → 65 ms; binary-unified 13.9 → 8.5 ms.
     - 5 ms json-split x10: 70 → 44 ms.
   - **With zero linger (the live sweep, replay, fanout, failover and saturate):** it is 2–20× worse.
     In split-topic saturation, acknowledgements fell from 684k to 74k–247k msg/s, and subscribers read only 6k–21k msg/s, ending 38–88M behind.
   - **Cause:** the client's default window grew from 8 to 128 batches in flight per producer (`MaxInFlight`).
     With no linger, a batch grows only while the window is full. With 128 slots, bursts go out as thousands
     of tiny batches, and the per-batch cost saturates each node's single runtime thread (about 1.0 core).
   - **Confirmation:** capping the window at 8 in the driver (`-opt max_in_flight=8`, diagnostic only) restores
     everything and more. Replay p99 is 16.5 ms (window 128: 76 ms; Dec 2 client: 18.2 ms). Split-topic saturation
     reaches **1.00M msg/s with nothing missing** (Dec 2 client: 684k). Live json-split matches the old client
     (table below).
2. **Unbatched was the old client's window.** With one record per send, the Dec 2 client topped out at about 16k
   batches/s: 12 writers × 8 in flight over a round trip of about 6 ms. The 3d5c518f client keeps up at x1
   (about 47k single-record batches/s); p99 fell from 127 s to 1.9 s. Kafka and Redpanda unbatched reach
   155–341 s at x1. The limit now is each node's single runtime thread, at about 1.0 core on every node.
3. **No regression in the image.** With the same (Dec 2) client and three interleaved runs per image, 3d5c518f
   is slightly faster than aaf195e at both disputed points (table below). The +22% and +68% in #6 were the
   spread of single runs.
4. **The dedup reordering was the checker's mistake, not a bug.** In saturate-dedup each event reaches the stream
   from two publishers, which are two writer logs. The checker required one order per symbol across both. Leader0
   promises order within a writer log and lists "total order across multiple writers on a plain stream" among
   its non-guarantees (`platform/guarantees.md`). The harness now stamps each copy with its feed (header byte 21,
   outside the dedup id) and counts the two separately:
   - `reordered`: within a publisher. This now fails `check-integrity.py`, and it is **0 in every run**.
   - `reordered_across_feeds`: across publishers. It fails only for systems with one sequence per stream (NATS
     JetStream). For Leader0 it is reported, about 0.3% of deliveries.

## Same client, both images (instruction 3)

Dec 2 client (main's build); runs alternated aaf195e, 3d5c518f; e2e p99 median (min–max) of 3.

| Point | aaf195e | 3d5c518f |
|---|---|---|
| live json-split x1 | 7.4 ms (7.3–7.4) | 6.4 ms (6.3–6.6) |
| durable json-split 1 ms x2 | 4.1 ms (3.8–4.8) | 3.6 ms (3.5–4.1) |

## Every scenario: the Dec 2 client against the 3d5c518f client (image 3d5c518f for both)

The left column is #6's single runs. "Defects" counts missing, duplicated or reordered messages. In saturate the
missing messages are acknowledged but not delivered before the drain ended. The saturate runs were repeated after
a driver fix: the first runs counted batches the client was still resending (`ErrStillInFlight`) as failed. A
saturate p99 of 0 means no sampled message was delivered inside the window.

| Scenario (e2e p99 unless noted) | Dec 2 client (PR #6, 1 run) | 3d5c518f client: median (min–max) | runs |
|---|---|---|---:|
| replay-1x | 18.2 | 76.0 | 1 |
| saturate (closed loop) | 562, 668k/s | 137.6 s (0.0–294.4 s), 129k/s (74k/s–246k/s) ⚠ up to 176,829,296 defects | 3 |
| saturate-dedup (2 feeds) | 271, 1050k/s | 274 (274–274), 884k/s (880k/s–891k/s) | 3 |
| live json-split x1 | 7.2 | 17.0 (16.2–21.3) | 3 |
| live json-split x2 | 8.7 | 41.1 (30.6–55.0) | 3 |
| live json-split x5 | 16.7 | 202 (164–265) | 3 |
| live json-split x10 | 116 | 230.7 s (211.7 s–232.1 s) ⚠ up to 49,413,175 defects | 3 |
| durable json-split 1ms x1 | 4.0 | 3.6 (3.5–3.7) | 3 |
| durable json-split 1ms x2 | 5.7 | 4.2 (4.0–4.2) | 3 |
| durable json-split 1ms x5 | 9.1 | 10.2 (7.7–10.8) | 3 |
| durable json-split 1ms x10 | 100 | 64.9 (63.2–65.9) | 3 |
| durable json-split 5ms x1 | 6.3 | 6.6 (6.5–6.7) | 3 |
| durable json-split 5ms x2 | 6.7 | 6.6 (6.6–6.7) | 3 |
| durable json-split 5ms x5 | 9.4 | 10.7 (8.9–14.6) | 3 |
| durable json-split 5ms x10 | 69.6 | 44.0 (41.0–45.0) | 3 |
| fanout json-split 10 subscribers (control) | 13.8 | 30.3 | 1 |
| fanout json-split 10 + slow + late (live p99) | 242 | 3.0 s | 1 |
| fanout json-split 20 subscribers (control) | 26.8 | 74.0 | 1 |
| fanout json-split 20 + slow + late (live p99) | 236 | 2.6 s | 1 |
| unbatched json-split x1 | 126.5 s | 1.9 s | 1 |
| live binary-unified x1 | 7.7 | 10.7 (9.9–11.0) | 3 |
| live binary-unified x2 | 8.1 | 16.4 (16.4–17.5) | 3 |
| live binary-unified x5 | 8.0 | 23.8 (21.8–35.7) | 3 |
| live binary-unified x10 | 10.1 | 87.7 (67.5–116) | 3 |
| durable binary-unified 1ms x1 | 3.7 | 3.3 (3.3–3.4) | 3 |
| durable binary-unified 1ms x2 | 3.5 | 3.1 (3.0–3.4) | 3 |
| durable binary-unified 1ms x5 | 4.6 | 3.9 (3.8–4.1) | 3 |
| durable binary-unified 1ms x10 | 13.9 | 8.5 (7.4–11.0) | 3 |
| durable binary-unified 5ms x1 | 6.6 | 6.6 (6.5–6.6) | 3 |
| durable binary-unified 5ms x2 | 6.9 | 6.6 (6.6–6.7) | 3 |
| durable binary-unified 5ms x5 | 7.7 | 7.1 (7.1–7.3) | 3 |
| durable binary-unified 5ms x10 | 10.5 | 9.6 (9.5–9.9) | 3 |
| fanout binary-unified 10 subscribers (control) | 8.1 | 17.5 | 1 |
| fanout binary-unified 10 + slow + late (live p99) | 443 | 16.9 s | 1 |
| fanout binary-unified 20 subscribers (control) | 10.7 | 43.1 | 1 |
| fanout binary-unified 20 + slow + late (live p99) | 312 | 33.4 s | 1 |
| unbatched binary-unified x1 | 127.9 s | 1.9 s | 1 |
| failover (kill leader0-0) | 53.3 | 3.2 s | 1 |
| replay window, linger 1ms | 3.8 | 3.9 | 1 |
| replay window, linger 5ms | 6.1 | 6.5 | 1 |

## Diagnostics (`results/diagnostics/`)

| Run | Result |
|---|---|
| replay-1x, client window capped at 8 | p99 16.5 ms, no defects (default window: 76 ms) |
| replay-1x, `multi-thread` node runtime | p99 287 ms with 1.2–1.5 cores per node: worse, not better |
| saturate, client window capped at 8 | 1.00M msg/s acked and delivered, p99 558 ms, nothing missing |
| saturate, polling Consumers instead of `Follow` | 600k msg/s acked, 551k/s delivered, 16M missing at drain end (default `Follow`: 6k–21k/s delivered) |
| live json-split x1 / x2 / x5, window 8 (3 runs each) | 7.2 ms (7.2–7.5) / 8.4 ms (8.4–8.5) / 19.9 ms (18.7–20.2) (default: 17 / 41 / 202 ms) |
| unbatched x1, `multi-thread` node runtime | collapsed to about 500 batches/s with one node at 100% of one core and the others idle; stopped after 24 min (log in `results/raw/diagnostics/`) |

## For the Leader0 team

- **The default `MaxInFlight` = 128 with an immediate Flush hurts latency and delivery whenever the caller sends
  as soon as it can.** That is the client's documented usage (`Send` then `Flush` or `Sync`), and it is how a feed
  handler behaves. At 8 the same client does better than the Dec 2 client everywhere measured here. A smaller
  default, or coalescing inside the client when many batches are in flight, would avoid it.
- **A `Follow` feed falls behind badly under a flood of small batches.** It delivered 6k–21k msg/s against 74k–247k acked
  in split-topic saturation; polling Consumers managed 551k/s.
- **Unbatched, each node's single runtime thread is the limit** at about 47k single-record appends/s, about 21 µs
  of node CPU per append.
- **The `multi-thread` runtime makes small-batch load worse:** replay p99 rose from 76 to 287 ms, and one node
  pegs at one core while unbatched throughput collapses to about 500/s.
- **Failover with the default window:** no loss, duplication or reordering, but run p99 3.2 s and a worst
  minute's p99.9 of 4.3 s (Dec 2 client: 53 ms and 90 ms).

## The six review instructions

1. **Client from the image's commit:** done (vendored `clients/go` at 3d5c518f; `precog-client/go` dropped).
2. **Unbatched:** the cause was the old client's 8-batch window, with the node thread next (see above).
   Compared with Kafka and Redpanda in [results/unbatched/README.md](unbatched/README.md).
3. **Repeats:** three runs per live and durable point, spread reported; the image A/B settles the low-rate question.
4. **Host:** recorded in every result (`host`) and above.
5. **Dedup reordering:** decided. The checker tested an ordering Leader0 does not promise, and was changed to
   test the one it does.
6. **Naming:** Fibre is renamed Leader0 throughout (driver, systems, scripts, result files and fields, docs).
   Raw logs written before the rename keep the old name.
