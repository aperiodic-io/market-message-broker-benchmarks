These are development probes, not benchmark comparisons. They were run while
the harness was changing; several used four client CPUs and exceeded the 40%
client CPU budget. The fan-out probe tests the slow/late subscriber mechanics,
and the previous-live Core NATS point predates later recorder changes. Use the
versioned matrix results and their validity reports for analysis instead.

`unbatched/` holds one-minute functional probes of `linger=0 batch_records=1`
(binary/unified at 1x; QuestDB JSON/split). Each `results/raw/smoke/unbatched/*.mdbench.log`
shows records per batch from `-opt batch_stats=true`. Kafka and Redpanda use the
vendored franz-go fork; Leader0 (then named Fibre) was rerun after an unrelated CPU-heavy workload on the
host stopped. Every probe had zero missing, duplicate and reordered deliveries; Kafka's
292,788 failed sends were records still buffered when the 60 s drain ended (franz-go
allows one in-flight produce request per broker with idempotence).
