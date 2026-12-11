# Leader0 on main at ba97e82, two threads per node, push reads (2026-12-11)

This follows up aperiodic-io/darkfiber#841. Every Leader0 scenario was rerun from 12:25 to 17:47 UTC with:

- **Image:** `ghcr.io/aperiodic-io/leader0@sha256:fa00a271d97b0fbb37ed8f612b3fb11811ea061e21a8c1d9712f686e1b8adcbb`
  (`sha-ba97e82b`), pinned in `systems/leader0/compose.yaml`.
- **Client:** `github.com/aperiodic-io/leader0/clients/go@db7b523`. It has one writer per connection, handles
  replies on the read loop, and adds `Client.Tail`.
- **Nodes:** `serve … --threads 2`, since each node has two cores to itself. Every result records the container
  command in `broker_commands`.
- **Harness:** one pinned build, `harness.binary_sha256_16 = 8796bb62f9b6958d` (revision 5e82437).
  The failover rerun with `read=tail` used `d55ad1ff50294d89` (f7a756b), which adds that read mode.
- **Unchanged from [691158c](LEADER0-691158c.md):** host, CPU layout (brokers 0-5, two cores per node;
  client 6-13), 200 µs between nodes, `flush_delay_ms` 100, 256 MiB segments, batching policy v3,
  three runs per live/durable point and per saturation. The driver's window cap stays removed.

**Delivery:** no run lost, duplicated or reordered a message per writer, and no publish failed.
The exceptions are the push fanout and failover cases below, where "missing" means not yet delivered
when the run ended; every publish was acknowledged.

## Summary, in order of impact

1. **Regression: publishing collapses after a node failure.** After `leader0-0` is killed, the
   producers manage only about 17k msg/s against the 45–70k msg/s schedule, for the rest of the run.
   Ack p99 goes from 2.3 s (691158c) to 241 s. Nothing is lost.
   - The 691158c image with the db7b523 client does the same, so the cause is in the **Go client**
     between 4d76075 and db7b523, not the node or `--threads`.
2. **A slow push (`Follow`) subscriber sets the pace for every live subscriber**
   (darkfiber#841, now rewritten around this).
   - With one slow subscriber beside 10 live ones, the live p99 is 5.3 s. Polling, with a slow and a late reader, it's 17 ms.
   - With binary-unified (one stream), the 10 live subscribers slowed to the slow reader's 1–2k msg/s;
     20–37M events were still undelivered when the drain ended.
3. **A `Follow` ends when any one of its nodes goes, and has no position.**
   - With #815 spreading a `Follow` over nodes, killing one node ends every subscriber's `Follow`.
   - The driver now logs that. Resuming needs `Tail`, which recovered with nothing missing.
4. **json-split x10** is still above 10 ms: 29 ms, down from 58.

Improvements, all measured with nothing lost:

- **Saturation:** 1.09M–1.11M → **1.42M–1.46M msg/s**, all delivered in order.
- **Dedup saturation:** 541k → **832k unique msg/s**.
- **Replay:** p99 14.8 → **9.4 ms**, the lowest of any system in the README.
- **Live and durable:** every live point is faster. binary-unified is under 10 ms at every rate, live and
  durable; json-split now passes live x5 (6.6 ms).
- **Fanout with the driver polling, as before:** live p99 beside a slow and a late reader is 7–42 ms,
  down from 0.44–2.1 s. Both binary-unified points pass. The history-read fix (#846) works.
- **Client CPU:** 32–41% lower with binary payloads at the same rate, and 7–21% lower with JSON.

## Medians of three runs, e2e p99 (ms), 691158c → ba97e82

| | x1 | x2 | x5 | x10 |
|---|---:|---:|---:|---:|
| live json-split | 7.5 → **3.7** | 8.8 → **4.1** | 22.1 → **6.6** | 57.5 → 29.4 |
| live binary-unified | 6.7 → **3.6** | 7.3 → **3.2** | 6.8 → **3.7** | 8.3 → **5.8** |
| durable 1 ms json-split | 3.7 → **3.8** | 4.0 → **4.4** | 8.0 → **7.6** | 49.7 → 29.7 |
| durable 5 ms json-split | 6.4 → **6.4** | 6.5 → **6.4** | 8.2 → **8.2** | 37.3 → 27.2 |
| durable 1 ms binary-unified | 3.3 → **3.4** | 3.0 → **3.4** | 3.5 → **3.7** | 5.3 → **6.2** |
| durable 5 ms binary-unified | 6.5 → **6.5** | 6.7 → **6.5** | 7.0 → **6.9** | 8.5 → **8.3** |

- **Bold** is under 10 ms.
- **Ranges** (min–max) for ba97e82: live json-split 3.5–3.9, 4.0–4.1, 6.4–7.6, 27.9–31.0; live binary-unified
  3.3–3.6, 2.9–3.2, 3.5–4.2, 5.7–6.8.
- **Durable 1 ms, low rates:** 0.1–0.6 ms slower (binary x10: 5.3 → 6.2). Two threads add a little latency
  where the node isn't busy.

## Threads per node, live json-split (median of three, e2e p99 ms)

| | x5 | x10 |
|---|---:|---:|
| `--threads 2` (multi-thread runtime, the headline) | **6.6** (6.4–7.6) | 29.4 (27.9–31.0) |
| `--threads 1` (multi-thread runtime, one worker) | **8.2** (7.1–10.5) | 39.6 (34.4–43.3) |
| `--runtime current-thread` (Leader0's default; what 691158c ran) | **7.2** (6.7–10.5) | 34.7 (27.8–37.2) |

- **Results at x10:** two threads cut it by 15–26%.
- **One thread:** `--threads 1` is slightly worse than the current-thread runtime.
- **Comparing to 691158c:** with one thread, ba97e82 is already well ahead (x5: 22.1 → 7.2 ms; x10: 57.5 → 34.7 ms).
  Most of the gain is #809 and #821 plus the client, not the second thread.

## Other scenarios

| Scenario | 691158c | ba97e82 |
|---|---|---|
| replay-1x (18 min, 38k msg/s avg, 84k peaks) | p99 14.8 ms, p99.9 29.7, max 73 | p99 **9.4 ms**, p99.9 16.4, max 44 |
| saturate (8 publishers, 200k in flight) | 1,087k–1,113k msg/s; client 4.1 cores | **1,421k–1,460k msg/s**, all delivered in order; client 5.2 cores |
| saturate-dedup | 540k–543k unique msg/s | **827k–838k unique msg/s**; every event once, in order per publisher |
| failover, `Follow` subscribers (default) | p99 2.3 s, nothing missing | every `Follow` ended at the kill: 5.5M per subscriber not delivered; ack p99 242 s |
| failover, `Tail` subscribers (`read=tail`) | – | nothing missing; but p99 238 s, ack p99 241 s (publishing collapsed, item 1) |
| kafka-analysis replay, 1 ms linger | p99 3.81 ms | p99 3.63 ms |
| kafka-analysis replay, 5 ms linger | p99 6.49 ms | p99 6.25 ms |

**Saturation numbers:**
- The 1.45M msg/s is above the README's "harness floor" row (1.31M). That row was measured with the old
  harness and is out of date.
- The client used 5.1–5.2 of its 8 cores, within the 6-core budget.

**Dedup order:** per publisher, nothing was reordered. Across the two publishers, 14.5–15.0M deliveries per run
(about 6%) were out of order, against 37k–80k at 691158c. Leader0 doesn't promise order across writers,
and the checker doesn't fail it. It probably comes from the two-thread runtime interleaving the two writers differently.

## Fanout: 10 or 20 live subscribers, plus one slow (1 ms per event) and one late (from the start, at 90 s)

Each cell is the live subscribers' p99. "Control" is the live subscribers alone. "Poll" is the driver as it was
(`Consumer.Poll` with a 100 µs–1 ms backoff). "Push" is `Follow.Next` for live and slow subscribers, and
`Tail.Next` from the start for the late one.

| | 691158c control | 691158c with slow + late (poll) | ba97e82 control (poll) | ba97e82 with slow + late (poll) | ba97e82 control (push) | ba97e82 with slow + late (push) |
|---|---:|---:|---:|---:|---:|---:|
| json-split, 10 live | 13.4 | 1,794 | 11.3 | **17.3** | 4.5 | 5,558 |
| json-split, 20 live | 26.0 | 2,142 | 19.9 | **36.1** | 6.5 | 6,615 |
| binary-unified, 10 live | 8.7 | 445 | 5.9 | **6.8** (pass) | 4.2 | 157,811 ⚠ |
| binary-unified, 20 live | 9.8 | 15,139 | 8.0 | **8.8** (pass) | 5.0 | 148,374 ⚠ |

- **Poll mode:** nothing missing, duplicated or reordered. The late reader received all 3,914,828 events.
- **Push, json-split:** the same. The live subscribers stall in bursts and catch up.
- **Push, binary-unified (⚠):**
  - From about t=80 s, the 10 or 20 live subscribers slow to the slow reader's pace, 1–2k msg/s against 45k published.
  - When the drain ended, they had received about 1.85M of 3.91M events each (20.7M and 37.4M in total not delivered).
  - The late `Tail` reader is held back the same way.
- **Diagnostic** (`fanout/json-split/leader0-push-slow-only-10`): 10 live `Follow` subscribers and the slow one,
  no late reader. The live p99 is 5.3 s for all 10, so the slow push subscriber alone causes it. The late `Tail`
  reader does not (smoke run: 5.2 → 6.5 ms with it).
- **Control columns:** push is faster than poll (4.5 against 11.3 ms) because the poll backoff adds up to 1 ms.

## Failover diagnostics (`results/diagnostics/failover-ba97e82/`)

The same failover test (`scripts/failover-test.sh leader0 leader0-0`, kill at about 87 s into a 3-minute run),
every subscriber on `Tail`:

| Image | Node runtime | Client | Ack p99 | e2e p99 | Missing |
|---|---|---|---:|---:|---:|
| 691158c | current-thread | 4d76075 | 2.3 s | 2.3 s | 0 (with `Follow`; last night's run) |
| 691158c | current-thread | **db7b523** | **243 s** | 241 s | 0 |
| ba97e82 | current-thread | db7b523 | 237 s | 236 s | 0 |
| ba97e82 | `--threads 2` | db7b523 | 241 s | 238 s | 0 |

- **Before the kill:** producers keep the schedule (45–55k msg/s).
- **After the kill:** they send about 17k msg/s until the end. The subscribers keep up with what is sent,
  lagging only about 90k.
- **Cause:** the open-loop pacer is held up by the producers' sends, so the client's append path is what slows down.
- **Where to look:** probably appends whose writer log sat on the dead node, waiting on a timeout or retrying,
  while holding the producer's window.

## Client CPU (live, average cores over the run, 691158c → ba97e82)

| | x1 | x2 | x5 | x10 |
|---|---:|---:|---:|---:|
| json-split | 2.61 → 2.06 (−21%) | 2.95 → 2.36 (−20%) | 3.36 → 2.76 (−18%) | 2.97 → 2.75 (−7%) |
| binary-unified | 2.53 → 1.50 (−41%) | 2.80 → 1.68 (−40%) | 3.12 → 1.96 (−37%) | 3.43 → 2.34 (−32%) |

Profile at live x5 json-split (`results/raw/profile/leader0-ba97e82-x5.cpu.prof`, 2.75 cores):

| Where | 691158c | ba97e82 |
|---|---:|---:|
| writes (`writev`) | 20.1% (`writeFrame`, one per frame) | 11.1% (`writeLoop`) |
| `context.WithTimeout` per request | 8.3% | gone |
| goroutine stack growth (`newstack`) | 6.0% | under 1% |
| `(*conn).readLoop` | 10.2% | **24.8%** (18.2% in `read` syscalls) |
| scheduler (`runtime.schedule`) | 15.6% | 21.2% |

About 7% of this profile is the run generating its message cache before the clock starts.

**What's left in the client:**
- **Reads are now the largest cost:** `readLoop` reads through a 64 KiB `bufio.Reader` with three `io.ReadFull`
  calls per frame. A larger buffer, or one read per frame, would cut the `read` syscalls.
- **Goroutines per append remain on some paths:** `gate.send` starts `go func() { g.answered(…) }()`
  (`client.go:1470–1483`), 3.6% of CPU.

## Changes to the benchmark

- **Pinned versions:** image and client pinned. Nodes on `--threads 2` through `LEADER0_RUNTIME_FLAG`/`LEADER0_RUNTIME_ARG`,
  so `--runtime current-thread` stays reachable.
- **Driver read modes:**
  - `-opt read=push`: `Follow` for the subscribers present from the start, and a `Tail` per stream from the beginning
    for the late one (`driver.Config.LateConsumer`).
  - `-opt read=tail`: a `Tail` per stream for every subscriber, resuming from its cursor on another node.
  - A `Follow` that ends is now logged.
- **Results:** record each broker container's command (`broker_commands`).
- **`market-matrix.sh`:** `LEADER0_FANOUT_READ` and `FANOUT_TAG` select the fanout variant; `LIVE_TAG` names live variants.
