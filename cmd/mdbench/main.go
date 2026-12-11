// mdbench replays a calibrated market-data window (quotes, L2 updates, trades for every symbol
// of the profile, one topic per channel) against a broker and measures it.
//
//	mdbench -system kafka -brokers 10.0.0.1:9092,... -profile profiles/binance-usdm-2025-10-10.json -out results/kafka.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime/pprof"
	"strings"
	"syscall"
	"time"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/bench"
	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
	_ "github.com/aperiodic-io/market-message-broker-benchmarks/internal/drivers"
	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

type opts map[string]string

func (o opts) String() string { return fmt.Sprint(map[string]string(o)) }
func (o opts) Set(s string) error {
	k, v, ok := strings.Cut(s, "=")
	if !ok {
		return fmt.Errorf("want key=value, got %q", s)
	}
	o[k] = v
	return nil
}

func main() {
	o := opts{}
	system := flag.String("system", "", "driver: "+strings.Join(driver.Names(), ", "))
	label := flag.String("label", "", "label of the run (default: the system)")
	brokers := flag.String("brokers", "", "comma-separated broker addresses")
	profile := flag.String("profile", "profiles/binance-usdm-2025-10-10.json", "market profile")
	minutes := flag.Int("minutes", 0, "measured minutes (0: the profile's)")
	warmup := flag.Int("warmup", -1, "warm-up minutes (-1: the profile's)")
	offset := flag.Int("offset", 0, "skip this many minutes of the profile first (for quick tests of later minutes)")
	scale := flag.Float64("scale", 1, "multiply every message rate")
	shards := flag.Int("shards", 4, "publishers (feed handlers), each owning a slice of the symbols")
	consumers := flag.Int("consumers", 2, "independent subscribers, each reading every topic")
	slowConsumer := flag.Int("slow-consumer", 0, "1-based subscriber to throttle (0 disables)")
	slowDelay := flag.Duration("slow-delay", 0, "delay before recording each message for the slow subscriber")
	lateConsumer := flag.Int("late-consumer", 0, "1-based subscriber that joins late (0 disables)")
	lateAfter := flag.Duration("late-after", 0, "late subscriber joins this long after the replay starts")
	unified := flag.Bool("unified", false, "one symbol-partitioned topic for all channels; checks cross-channel symbol order")
	payload := flag.String("payload", "json", "json or binary (64-byte trades/quotes; depth remains JSON)")
	partitions := flag.Int("partitions", 6, "partitions per topic")
	replicas := flag.Int("replicas", 3, "replication factor")
	ackReplicas := flag.Int("ack-replicas", 2, "copies a publish waits for")
	seed := flag.Uint64("seed", 1, "random seed of the generator")
	saturate := flag.Bool("saturate", false, "send as fast as the system takes the messages (at most -in-flight unacknowledged) for -warmup + -minutes of wall-clock time")
	inFlight := flag.Int("in-flight", 20000, "with -saturate: unacknowledged messages allowed")
	dupFeeds := flag.Int("dup-feeds", 1, "with -saturate: publish every message from this many independent feed handlers with the same dedup id (2: the system must deduplicate)")
	cache := flag.String("cache", "", "pre-generate the messages into this directory and replay them (keeps the generator off the client's core during the run)")
	drain := flag.Duration("drain", 2*time.Minute, "longest wait for consumers to catch up at the end")
	out := flag.String("out", "", "write the result JSON here (default stdout)")
	flag.Var(o, "opt", "driver option key=value (repeatable; common: linger=0, batch_bytes=1048576)")
	cpuprofile := flag.String("cpuprofile", "", "write a CPU profile here")
	flag.Parse()
	if *cpuprofile != "" {
		f, err := os.Create(*cpuprofile)
		if err != nil {
			log.Fatal(err)
		}
		_ = pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}
	if *system == "" {
		flag.Usage()
		os.Exit(2)
	}
	if *unified && *system == "questdb" {
		log.Fatal("QuestDB uses per-channel tables and does not support a unified broker topic")
	}
	if *payload == "binary" && *system == "questdb" {
		log.Fatal("QuestDB's VARCHAR ingestion path does not support binary payloads")
	}
	if *dupFeeds < 1 || *dupFeeds > gen.MaxFeeds {
		log.Fatalf("-dup-feeds must be 1 to %d", gen.MaxFeeds)
	}
	if *lateConsumer > 0 && (*system == "nats-core" || (*system == "leader0" && o["read"] != "poll" && o["read"] != "push" && o["read"] != "tail")) {
		log.Fatal("late replay requires a history-capable consumer; Leader0 requires -opt read=poll, push or tail and Core NATS has no replay")
	}
	if *label == "" {
		*label = *system
	}
	p, err := gen.Load(*profile)
	if err != nil {
		log.Fatal(err)
	}
	cfg := driver.Config{
		Brokers: *brokers, Topics: []string{"md.trades", "md.quotes", "md.l2"}, Partitions: *partitions, Consumers: *consumers, LateConsumer: *lateConsumer,
		Replicas: *replicas, AckReplicas: *ackReplicas, Options: o,
	}
	if *unified {
		cfg.Topics = []string{"md.feed"}
	}
	cfg, err = cfg.Normalize()
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("producer batching: linger=%s batch_bytes=%s batch_records=%s (NATS ignores these and publishes individual messages)", cfg.Options["linger"], cfg.Options["batch_bytes"], cfg.Options["batch_records"])
	d, err := driver.New(*system, cfg)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	res, err := bench.Run(ctx, d, bench.Options{
		System: *system, Label: *label, Profile: p, ProfilePath: *profile, Minutes: *minutes, Warmup: *warmup, Offset: *offset,
		Scale: *scale, Shards: *shards, Consumers: *consumers, Seed: *seed, CacheDir: *cache, Saturate: *saturate, InFlight: *inFlight, DupFeeds: *dupFeeds, Drain: *drain, Driver: cfg,
		SlowConsumer: *slowConsumer, SlowDelay: *slowDelay, LateConsumer: *lateConsumer, LateAfter: *lateAfter, Unified: *unified, PayloadFormat: *payload,
	})
	_ = d.Close()
	if err != nil {
		pprof.StopCPUProfile()
		log.Fatal(err)
	}
	b, _ := json.MarshalIndent(res, "", " ")
	if *out == "" {
		os.Stdout.Write(append(b, '\n'))
	} else if err := os.WriteFile(*out, b, 0o644); err != nil {
		log.Fatal(err)
	}
	c := res.Consumer[0]
	if res.Mode == "saturate" {
		t := res.Throughput
		if res.DupFeeds > 1 {
			log.Printf("%s: %d feed handlers: %.0f unique msg/s; duplicates delivered %d", res.Label, res.DupFeeds, t.UniqueAcked, c.Duplicates)
		}
		log.Printf("%s: saturated: %.0f msg/s acked (%.1f MB/s; seconds from %d to %d), %.0f msg/s delivered; e2e p50 %.1f ms p99 %.1f ms; missing %d",
			res.Label, t.Acked, t.AckedMBps, t.AckedMin, t.AckedPeak, t.Delivered, res.E2E.P50, res.E2E.P99, c.Missing)
		return
	}
	log.Printf("%s: %.0f msg/s avg (peak %d/s), e2e p50 %.2f ms p99 %.2f ms p99.9 %.2f ms max %.1f ms; ack p99 %.2f ms; missing %d dup %d reordered %d",
		res.Label, res.AvgRate, res.PeakRate, res.E2E.P50, res.E2E.P99, res.E2E.P999, res.E2E.Max, res.Ack.P99, c.Missing, c.Duplicates, c.Reordered)
}
