# Push fanout on the image with darkfiber#926 (2026-12-13)

Does a slow `Follow` subscriber still stall the live ones (darkfiber#919) once #926 is in? Leader0's push fanout steps
were rerun on `ghcr.io/aperiodic-io/leader0@sha256:58888988f53d7ca900e7cd21a0b4e88660b97ab36f5a5e88b17b5310fa2628fd`
(`sha-185ec57`, the merge of #926), nodes `--threads 2`. Everything else is the same as the 1815d0d rerun in
[LEADER0-1815d0d-9d0b065.md](../../LEADER0-1815d0d-9d0b065.md): Go client 9d0b065, harness `78e952393af49b1d`, CPU
layout, 200 µs between nodes. Run 12:10–12:40 UTC; other tenants used 13–24% of the host's CPU (`status.txt`).

The image carries the ten other darkfiber commits between 1815d0d and 185ec57 too (#912, #906, #901, #913, #914,
#916, #918, #915, #920, #925), so this shows the stalls are gone on this image, not that #926 alone removed them.

Live subscribers at x1 with `-opt read=push`, beside one that takes 1 ms per message and one that joins 90 s late
(and alone, the control). A stall second is a measured second whose p99 is at least 50 ms.

| | 1815d0d: e2e p99 (ms) | stall seconds | worst (ms) | 185ec57: e2e p99 (ms) | stall seconds | worst (ms) |
|---|---:|---:|---:|---:|---:|---:|
| JSON, 10 live, with | 15.5 | 3 | 103 | **10.5** | 0 | 51 |
| JSON, 20 live, with | 21.9 | 3 | 87 | **11.5** | 0 | 59 |
| binary, 10 live, with | 73.0 | 11 | 147 | **6.1** | 0 | 28 |
| binary, 20 live, with | 79.6 | 9 | 178 | **9.0** | 1 | 133 |
| JSON, 10 live, alone | 5.5 | 0 | 19 | 5.1 | 0 | 25 |
| JSON, 20 live, alone | 7.6 | 0 | 39 | 6.6 | 0 | 25 |
| binary, 10 live, alone | 4.5 | 0 | 16 | 4.5 | 1 | 63 |
| binary, 20 live, alone | 6.2 | 0 | 24 | 5.9 | 0 | 24 |
| JSON, slow reader only, 10 live | 10.3 | 4 | 92 | **6.3** | 0 | 40 |

- With the slow and late readers, live p99 is now 1.6–5.4 ms above the control (it was 10–73 ms above). Binary with
  the slow reader went from 73–80 ms to 6–9 ms, on a par with polling on 1815d0d (6.9–8.8 ms).
- One stall second is left in the binary 20-live run (125 ms p99 at second 70), about what the control shows once
  (63 ms), so it is not attributable to the slow reader.
- Delivery: every live subscriber and the late reader received all 3,914,828 messages, in order, no duplicates, no
  failed publishes. The slow reader got about 220k, as on 1815d0d (it falls behind by design).

Files: per payload, the results (`leader0-push-185ec57-*.json`, `*.report.txt`) and `raw/` (client logs, resource
samples, with broker memory computed by the fixed `merge_resources.py`); `logs/` the step logs; `run.sh` the script.
