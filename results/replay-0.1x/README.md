| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, cascade minutes | publish ack p99 | delivered | broker CPU (cores of 3) | client CPU, busiest 10 s (of 1) |
|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| harness floor (no broker) | 0.11 | 0.63 | 4.09 | 141 | 0.79 | 0.46 | 0.43 | all, in order | – | 0.22 |
| Precog | 1.62 | 8.00 | 47.5 | 200 | 9.57 | 7.74 | n/a | all, in order | 0.77 | 0.51 |
| Apache Kafka | 5.05 | 40.8 | 69.6 | 187 | 19.8 | 45.2 | 39.9 | all, in order | 2.37 | 0.80 |
| Solace PubSub+ Standard (HA) | 3.13 | 45.1 | 488 | 911 | 32.1 | 39.0 | 175 | all, in order | 1.75 | 0.71 |
