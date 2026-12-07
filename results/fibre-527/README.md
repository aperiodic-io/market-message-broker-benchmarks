# Fibre #527 re-run: saturation, `a030d28` (before #692) against `2d08000` (latest main)

3 nodes on 2 CPUs (cpuset 0-1), client on the other 2, acknowledged on 2 copies, 8 producers,
200k in flight, 1 min warm-up + 5 min measured, 3 runs per cell, images alternated within each
round. Images built from source from aperiodic-io/fiber (no pullable published image exists for
these commits). 12 runs, nothing missing or failed in any.

| Image | Runtime | Acked msg/s, median (min–max) | Sustained floor (p5 of 10 s) | Ack p50 / p99 ms | e2e p50 / p99 ms | Node CPU (cores of 2) |
|---|---|---|---|---|---|---|
| `prev-a030d28` | multi-thread | 505k (501k–509k) | 415k | 314 / 1238 | 180 / 1094 | 0.89 |
| `latest-2d08000` | multi-thread | 502k (497k–513k) | 424k | 314 / 1267 | 181 / 1106 | 0.89 |
| `prev-a030d28` | current-thread | 474k (466k–487k) | 408k | 323 / 1321 | 203 / 1185 | 0.80 |
| `latest-2d08000` | current-thread | 487k (486k–488k) | 417k | 321 / 1347 | 201 / 1211 | 0.79 |

Latest against previous, median acked: multi-thread -0.7%, current-thread +2.7%.
Current-thread against multi-thread: previous -6.2%, latest -3.0%.

Files: `<image>-<runtime>-r<n>.json` (one per run); `smoke.json` is a 1+1 minute check, not part of the comparison.
