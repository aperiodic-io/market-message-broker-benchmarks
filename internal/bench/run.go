// Package bench runs the market-data workload against a driver and measures it.
package bench

import (
	"context"
	"encoding/binary"
	"fmt"
	"log"
	"math"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

// Options configure a run.
type Options struct {
	System        string
	Label         string
	Profile       *gen.Profile
	ProfilePath   string
	Minutes       int     // measured minutes to run (<= profile's); 0 = all
	Offset        int     // skip this many minutes of the profile (warm-up first), for quick tests of later minutes
	Warmup        int     // warm-up minutes (<= profile's); -1 = profile's
	Scale         float64 // rate multiplier
	Shards        int     // producer shards
	Consumers     int     // independent subscribers, each reading everything
	Seed          uint64
	CacheDir      string        // pre-generate the messages here and replay them ("": generate while running)
	Drain         time.Duration // how long to wait for consumers to catch up at the end
	Driver        driver.Config
	SlowConsumer  int
	SlowDelay     time.Duration
	LateConsumer  int
	LateAfter     time.Duration
	Unified       bool
	PayloadFormat string

	// Saturate sends the same messages as fast as the system takes them instead of on schedule:
	// at most InFlight unacknowledged at a time (the system's back-pressure sets the pace), for
	// Warmup minutes and then Minutes measured minutes of wall-clock time, looping over the
	// scenario's messages with fresh sequence numbers.
	Saturate bool
	InFlight int
	// DupFeeds publishes every message from this many independent feed handlers (each its own
	// set of publishers) with the same dedup id; 1 is the normal case.
	DupFeeds int
}

// Run runs the workload and returns its result.
func Run(ctx context.Context, d driver.Driver, o Options) (*Result, error) {
	var err error
	o.Driver, err = o.Driver.Normalize()
	if err != nil {
		return nil, err
	}
	if o.PayloadFormat == "" {
		o.PayloadFormat = "json"
	}
	if o.PayloadFormat != "json" && o.PayloadFormat != "binary" {
		return nil, fmt.Errorf("payload format must be json or binary")
	}
	p := *o.Profile
	full := *o.Profile // the whole scenario: what a saturation run loops over
	if o.Saturate {
		// wall-clock minutes; the messages come from the whole profile (below)
		p.WarmupMinutes, p.Minutes = max(0, o.Warmup), max(1, o.Minutes)
		o.Offset, o.Warmup, o.Minutes = 0, -1, 0
	}
	if o.Offset > 0 {
		skipWarm := min(o.Offset, p.WarmupMinutes)
		skipMeasured := min(o.Offset-skipWarm, p.Minutes-1)
		p.Symbols = trimBars(p.Symbols, skipWarm+skipMeasured, len(p.Symbols[0].Bars))
		p.StartMs += int64(skipWarm+skipMeasured) * 60_000
		p.WarmupMinutes -= skipWarm
		p.Minutes -= skipMeasured
		// An explicit warm-up applies to the selected window even when the offset
		// has skipped the original profile's warm-up. Leave at least one measured minute.
		if o.Warmup > p.WarmupMinutes {
			extra := min(o.Warmup-p.WarmupMinutes, p.Minutes-1)
			p.WarmupMinutes += extra
			p.Minutes -= extra
		}
	}
	// Trim the profile to the requested warm-up and minutes (the warm-up minutes are the ones
	// just before the measured window).
	warm := p.WarmupMinutes
	if o.Warmup >= 0 && o.Warmup < warm {
		cut := warm - o.Warmup
		p.Symbols = trimBars(p.Symbols, cut, len(p.Symbols[0].Bars))
		p.StartMs += int64(cut) * 60_000
		warm = o.Warmup
	}
	mins := p.Minutes
	if o.Minutes > 0 && o.Minutes < mins {
		mins = o.Minutes
	}
	p.WarmupMinutes, p.Minutes = warm, mins
	if !o.Saturate {
		if err := p.Rebuild(); err != nil {
			return nil, err
		}
	}
	seconds := p.TotalMinutes() * 60
	if o.SlowConsumer < 0 || o.SlowConsumer > o.Consumers || o.LateConsumer < 0 || o.LateConsumer > o.Consumers ||
		o.SlowDelay < 0 || o.LateAfter < 0 || (o.LateConsumer > 0 && o.LateAfter >= time.Duration(seconds)*time.Second) ||
		(o.SlowConsumer > 0 && o.SlowConsumer == o.LateConsumer) {
		return nil, fmt.Errorf("invalid slow or late consumer configuration")
	}
	// Payloads are short-lived garbage. Collecting on a schedule makes the pacer late (mark
	// assists), so collect only near a memory limit (the container has 4 GiB): measured with the
	// null driver, this takes the harness's own p99.9 from ~6 ms to ~1.6 ms.
	// The pacer sleeps in a system call on its own thread: the clients need another.
	if runtime.GOMAXPROCS(0) < 4 {
		runtime.GOMAXPROCS(4)
	}
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(-1)
		debug.SetMemoryLimit(2560 << 20)
	}

	if err := d.Setup(ctx); err != nil {
		return nil, fmt.Errorf("setup: %w", err)
	}

	// The messages come from the cache file (generated once per scenario, before the clock
	// starts), or from a generator running ahead of the clock in 100 ms slices. Either way one
	// pacer hands each message to its symbol's publisher at its intended time.
	feed := make(chan []gen.Event, 20)
	if o.Saturate && o.CacheDir == "" {
		return nil, fmt.Errorf("a saturation run needs a message cache (-cache)")
	}
	if o.CacheDir != "" {
		cp := &p
		if o.Saturate {
			cp = &full
		}
		path := cachePath(o.CacheDir, cp, o.Scale, o.Seed, o.PayloadFormat)
		if err := ensureCache(path, cp, o.Scale, o.Seed, o.PayloadFormat == "binary"); err != nil {
			return nil, fmt.Errorf("message cache: %w", err)
		}
		go func() {
			backgroundThread()
			if err := replayCache(ctx, path, feed, o.Saturate); err != nil {
				log.Printf("replay: %v", err)
			}
		}()
	} else {
		g := gen.New(&p, 0, 1, o.Scale, o.Seed)
		g.SetCompact(o.PayloadFormat == "binary")
		go func() {
			backgroundThread()
			defer close(feed)
			for {
				evs, ok := g.Next()
				if !ok {
					return
				}
				select {
				case feed <- evs:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	feeds := max(1, o.DupFeeds)
	producers := make([]driver.Producer, o.Shards*feeds)
	for i := range producers {
		pr, err := d.NewProducer(ctx, i)
		if err != nil {
			return nil, fmt.Errorf("producer %d: %w", i, err)
		}
		producers[i] = pr
	}

	// Start a little in the future so every subscriber is ready.
	startNs := nowNs() + 3e9
	measureFromNs := startNs + int64(warm)*60e9
	start, measureFrom := unixTime(startNs), unixTime(measureFromNs)
	cctx, cancelConsumers := context.WithCancel(ctx)
	defer cancelConsumers()
	recs := make([]*recorder, o.Consumers)
	lateReady := make(chan error, 1)
	for i := range recs {
		recs[i] = newRecorder(len(p.Symbols), startNs, measureFromNs, seconds, i == 0)
		for _, leaf := range recs[i].leaves() {
			leaf.strictSymbolOrder = o.Unified
			if o.Saturate {
				leaf.sample = latencySample
			}
		}
		h := driver.Handler(recs[i].handle)
		if i+1 == o.SlowConsumer && o.SlowDelay > 0 {
			inner := h
			h = func(v []byte) { time.Sleep(o.SlowDelay); inner(v) }
		}
		if i+1 == o.LateConsumer {
			id, handler := i, h
			go func() {
				timer := time.NewTimer(max(0, time.Until(start.Add(o.LateAfter))))
				defer timer.Stop()
				select {
				case <-timer.C:
					lateReady <- d.Consume(cctx, id, handler)
				case <-cctx.Done():
					lateReady <- cctx.Err()
				}
			}()
			continue
		}
		if err := d.Consume(cctx, i, h); err != nil {
			return nil, fmt.Errorf("consumer %d: %w", i, err)
		}
	}
	mode := fmt.Sprintf("scale %.2f", o.Scale)
	if o.Saturate {
		mode = fmt.Sprintf("saturating, %d in flight", o.InFlight)
	}
	log.Printf("%s: %d symbols, %d shards, %d consumers, %d+%d minutes, %s, starting",
		o.System, len(p.Symbols), o.Shards, o.Consumers, warm, mins, mode)

	stats := make([]*shardStats, o.Shards*feeds)
	for i := range stats {
		stats[i] = newShardStats(seconds)
	}
	var wg sync.WaitGroup
	var produced atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		if o.Saturate {
			saturate(ctx, producers, feed, stats, startNs, measureFromNs, startNs+int64(seconds)*1e9,
				o.InFlight, o.Driver.Partitions, feeds, o.Unified, &produced, &p)
		} else {
			pace(ctx, producers, feed, stats, startNs, measureFromNs, o.Driver.Partitions, o.Unified, &produced, &p)
		}
	}()
	progress := time.NewTicker(30 * time.Second)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
loop:
	for {
		select {
		case <-done:
			break loop
		case <-progress.C:
			r0, _, _ := recs[0].snapshot()
			el := time.Since(start).Seconds()
			log.Printf("  t=%4.0fs produced=%d consumed[0]=%d lag=%d", el, produced.Load(), r0, produced.Load()-r0)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	progress.Stop()
	if o.LateConsumer > 0 {
		select {
		case err := <-lateReady:
			if err != nil {
				return nil, fmt.Errorf("late consumer: %w", err)
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	end := time.Now()

	// Wait for the acks, then for the consumers to catch up (or stall).
	deadline := time.Now().Add(o.Drain)
	var acked, failed, sent int64
	for {
		acked, failed, sent = 0, 0, 0
		for _, s := range stats {
			s.mu.Lock()
			acked, failed, sent = acked+s.acked, failed+s.failed, sent+s.sent
			s.mu.Unlock()
		}
		if acked+failed >= sent || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	for {
		caught := true
		for _, r := range recs {
			_, u, last := r.snapshot()
			if u < acked/int64(feeds) && nowNs()-last < 20e9 {
				caught = false
			}
		}
		if caught || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	drained := time.Now()
	for _, pr := range producers {
		_ = pr.Close()
	}
	cancelConsumers()
	return summarize(o, &p, start, measureFrom, end, drained, stats, recs), nil
}

func trimBars(syms []gen.Symbol, from, to int) []gen.Symbol {
	out := make([]gen.Symbol, len(syms))
	for i, s := range syms {
		s.Bars = s.Bars[from:to]
		out[i] = s
	}
	return out
}

// pace publishes every event at its intended time (open loop: a slow broker or client does
// not slow the schedule; the time it costs shows up in the latencies, which are measured from
// the intended time).
func pace(ctx context.Context, producers []driver.Producer, feed <-chan []gen.Event, stats []*shardStats,
	t0, mf int64, partitions int, unified bool, produced *atomic.Int64, p *gen.Profile) {
	pacerThread()
	shards := len(producers)
	noAckTimes := make([]bool, shards)
	for i, pr := range producers {
		_, noAckTimes[i] = pr.(interface{ AckTimesUnreliable() })
	}
	keys := make([][]byte, len(p.Symbols))
	for i, s := range p.Symbols {
		keys[i] = []byte(s.Symbol)
	}
	acks := ackPool{t0: t0}

	for evs := range feed {
		for i := range evs {
			e := &evs[i]
			target := t0 + e.At
			now := nowNs()
			// Waking the pacer costs CPU on the client's core: gaps under 50 µs are not slept,
			// and a message sent early is stamped with its actual send time (below), so
			// sending early never flatters a system.
			if target-now > 50_000 {
				for d := target - now; d > 0; d = target - now {
					preciseSleep(d)
					now = nowNs()
				}
			}
			stamp := min(target, now)
			if ctx.Err() != nil {
				return
			}
			shard := int(e.Sym) % shards
			st := stats[shard]
			gen.SetSendTime(e.Payload, stamp)
			// the pacer's own counters: no lock (read once the pacer has finished)
			st.sent++
			st.bytes += int64(len(e.Payload))
			if s := int(e.At / 1e9); s < len(st.perSec) {
				st.perSec[s]++
			}
			if target >= mf {
				_ = st.late.RecordValue(min(max(1, (now-target)/1e3), histMax))
			}
			produced.Add(1)
			a := acks.get(st, stamp, stamp >= mf && !noAckTimes[shard])
			producers[shard].Send(driver.Message{Topic: topicIndex(e.Ch, unified), Partition: int(e.Sym) % partitions, Key: keys[e.Sym], Value: e.Payload}, a.fn)
		}
	}
}

// ack is one message's acknowledgement callback, reused through ackPool so the pacer does not
// allocate a closure per message (at 500k messages a second that garbage alone forced a
// collection every few seconds).
type ack struct {
	pool   *ackPool
	st     *shardStats
	stamp  int64
	record bool
	fn     func(error) // a.done, bound once
}

type ackPool struct {
	t0   int64
	pool sync.Pool
}

func (p *ackPool) get(st *shardStats, stamp int64, record bool) *ack {
	a, _ := p.pool.Get().(*ack)
	if a == nil {
		a = &ack{pool: p}
		a.fn = a.done
	}
	a.st, a.stamp, a.record = st, stamp, record
	return a
}

func (a *ack) done(err error) {
	now := nowNs()
	st := a.st
	st.mu.Lock()
	if err != nil {
		st.failed++
		if st.firstErr == nil {
			st.firstErr = err
		}
	} else {
		st.acked++
		if a.record {
			_ = st.ack.RecordValue(min(max(1, (now-a.stamp)/1e3), histMax))
		}
		if i := int((now - a.pool.t0) / 1e9); i >= 0 && i < len(st.ackSec) {
			st.ackSec[i]++
		}
	}
	st.mu.Unlock()
	a.st = nil
	a.pool.pool.Put(a)
}

// latencySample: in saturation runs, latency is recorded for one message in this many.
const latencySample = 8

// saturate publishes the messages as fast as the system takes them, with at most inFlight
// unacknowledged, until stop. Latencies are measured from the actual send time.
func saturate(ctx context.Context, producers []driver.Producer, feed <-chan []gen.Event, stats []*shardStats,
	t0, mf, end int64, inFlight, partitions, feeds int, unified bool, produced *atomic.Int64, p *gen.Profile) {
	pacerThread()
	for d := t0 - nowNs(); d > 0; d = t0 - nowNs() {
		preciseSleep(d)
	}
	nprod := len(producers)
	shards := nprod / feeds
	noAckTimes := make([]bool, nprod)
	for i, pr := range producers {
		_, noAckTimes[i] = pr.(interface{ AckTimesUnreliable() })
	}
	keys := make([][]byte, len(p.Symbols))
	for i, s := range p.Symbols {
		keys[i] = []byte(s.Symbol)
	}
	var flying atomic.Int64
	// one acknowledgement callback per publisher, shared by every message (no allocation)
	fast := make([]func(error), nprod)
	for i := range fast {
		st := stats[i]
		fast[i] = func(err error) {
			flying.Add(-1)
			if err != nil {
				st.mu.Lock()
				st.failed++
				if st.firstErr == nil {
					st.firstErr = err
				}
				st.mu.Unlock()
				return
			}
			atomic.AddInt64(&st.acked, 1)
			if j := int((nowNs() - t0) / 1e9); j >= 0 && j < len(st.ackSec) {
				atomic.AddInt64(&st.ackSec[j], 1)
			}
		}
	}
	for evs := range feed {
		for i := range evs {
			e := &evs[i]
			for flying.Load() >= int64(inFlight) {
				preciseSleep(20_000)
			}
			now := nowNs()
			if now >= end || ctx.Err() != nil {
				return
			}
			gen.SetSendTime(e.Payload, now)
			var dedup []byte
			if feeds > 1 {
				// the message's identity: sequence, symbol and channel from its header
				dedup = e.Payload[8:21]
			}
			// latency is recorded for 1 message in latencySample (by sequence number): the
			// counts, and the subscribers' loss, duplicate and order checks, cover every message
			sampled := now >= mf && binary.LittleEndian.Uint64(e.Payload[8:16])%latencySample == 0
			for f := range feeds {
				shard := int(e.Sym)%shards + f*shards
				st := stats[shard]
				st.sent++ // (the pacer's own counters: no lock)
				st.bytes += int64(len(e.Payload))
				if s := int((now - t0) / 1e9); s >= 0 && s < len(st.perSec) {
					st.perSec[s]++
				}
				produced.Add(1)
				flying.Add(1)
				done := fast[shard]
				if sampled && !noAckTimes[shard] {
					stamp := now
					done = func(err error) {
						fast[shard](err)
						if err == nil {
							ack := max(1, (nowNs()-stamp)/1e3)
							st.mu.Lock()
							_ = st.ack.RecordValue(min(ack, histMax))
							st.mu.Unlock()
						}
					}
				}
				value := e.Payload
				if f > 0 {
					// each feed's copy names its feed (outside the dedup id), so subscribers can
					// check order per publisher as well as across publishers
					value = append([]byte(nil), e.Payload...)
					value[gen.FeedOffset] = byte(f)
				}
				producers[shard].Send(driver.Message{Topic: topicIndex(e.Ch, unified), Partition: int(e.Sym) % partitions, Key: keys[e.Sym], Value: value, DedupID: dedup}, done)
			}

		}
	}
}

// Percentiles in milliseconds.
type Percentiles struct {
	Count int64   `json:"count"`
	P50   float64 `json:"p50_ms"`
	P90   float64 `json:"p90_ms"`
	P99   float64 `json:"p99_ms"`
	P999  float64 `json:"p999_ms"`
	P9999 float64 `json:"p9999_ms"`
	Max   float64 `json:"max_ms"`
	Mean  float64 `json:"mean_ms"`
}

func pct(h *hdrhistogram.Histogram) Percentiles {
	if h == nil || h.TotalCount() == 0 {
		return Percentiles{}
	}
	ms := func(v int64) float64 { return math.Round(float64(v)/1e3*1000) / 1000 }
	return Percentiles{
		Count: h.TotalCount(),
		P50:   ms(h.ValueAtQuantile(50)), P90: ms(h.ValueAtQuantile(90)), P99: ms(h.ValueAtQuantile(99)),
		P999: ms(h.ValueAtQuantile(99.9)), P9999: ms(h.ValueAtQuantile(99.99)), Max: ms(h.Max()),
		Mean: math.Round(h.Mean()) / 1e3,
	}
}

func topicIndex(ch gen.Channel, unified bool) int {
	if unified {
		return 0
	}
	return int(ch)
}
