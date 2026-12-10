package bench

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

func TestUnifiedOrderAcrossChannels(t *testing.T) {
	now := time.Now()
	rec := newRecorder(1, now.UnixNano(), now.Add(-time.Second).UnixNano(), 10, true)
	rec.setStrict()
	r := rec.leaf[0] // symbol 0's leaf (handle goes through rec)
	send := func(ch gen.Channel, channelSeq, symbolSeq uint64) {
		b := make([]byte, gen.HeaderLen)
		binary.LittleEndian.PutUint64(b[0:8], uint64(now.UnixNano()))
		binary.LittleEndian.PutUint64(b[8:16], channelSeq)
		b[20] = byte(ch)
		binary.LittleEndian.PutUint64(b[24:32], symbolSeq)
		rec.handle(b)
	}
	send(gen.Trades, 1, 1)
	send(gen.Quotes, 1, 3)
	send(gen.L2, 1, 2)
	if r.reordered != 1 || r.unique != 3 || r.malformed != 0 {
		t.Fatalf("unique=%d reordered=%d malformed=%d", r.unique, r.reordered, r.malformed)
	}
	send(gen.L2, 1, 2)
	if r.duplicates != 1 || r.reordered != 1 {
		t.Fatalf("duplicate counted as reordering: duplicates=%d reordered=%d", r.duplicates, r.reordered)
	}
}

// With duplicate feeds, a deduplicated stream may deliver each event from either publisher's
// copy: order within each publisher is checked as reordered, a total order across publishers
// separately (not every system promises one).
func TestUnifiedOrderPerPublisher(t *testing.T) {
	now := time.Now()
	rec := newRecorder(1, now.UnixNano(), now.Add(-time.Second).UnixNano(), 10, true)
	rec.setStrict()
	r := rec.leaf[0] // symbol 0's leaf (handle goes through rec)
	send := func(feed byte, symbolSeq uint64) {
		b := make([]byte, gen.HeaderLen)
		binary.LittleEndian.PutUint64(b[0:8], uint64(now.UnixNano()))
		binary.LittleEndian.PutUint64(b[8:16], symbolSeq)
		b[gen.FeedOffset] = feed
		binary.LittleEndian.PutUint64(b[24:32], symbolSeq)
		rec.handle(b)
	}
	send(0, 1)
	send(1, 3) // feed 1's copy of 3 arrives first
	send(0, 2) // in order for feed 0; behind 3 across feeds
	send(1, 4)
	send(0, 2) // a duplicate is not reordering
	if r.reordered != 0 || r.reorderedAcross != 1 || r.unique != 4 || r.duplicates != 1 {
		t.Fatalf("unique=%d reordered=%d across=%d duplicates=%d", r.unique, r.reordered, r.reorderedAcross, r.duplicates)
	}
	send(1, 6)
	send(1, 5) // behind feed 1's own 6
	if r.reordered != 1 || r.reorderedAcross != 2 {
		t.Fatalf("a publisher's own order not checked: reordered=%d across=%d", r.reordered, r.reorderedAcross)
	}
}

func TestCacheReplayAdvancesBothSequenceSpaces(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.mdb")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteString(cacheMagic); err != nil {
		t.Fatal(err)
	}
	for i, ch := range []gen.Channel{gen.Trades, gen.Quotes} {
		var header [17]byte
		header[12] = byte(ch)
		binary.LittleEndian.PutUint32(header[13:], gen.HeaderLen)
		payload := make([]byte, gen.HeaderLen)
		payload[20] = byte(ch)
		binary.LittleEndian.PutUint64(payload[8:16], 1)
		binary.LittleEndian.PutUint64(payload[24:32], uint64(i+1))
		if _, err = f.Write(header[:]); err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write(payload); err != nil {
			t.Fatal(err)
		}
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	var maxima seqMax
	for pass := uint64(0); pass < 2; pass++ {
		feed := make(chan []gen.Event, 2)
		if err := replayPass(context.Background(), path, feed, pass, &maxima); err != nil {
			t.Fatal(err)
		}
		events := <-feed
		for i, e := range events {
			if got := binary.LittleEndian.Uint64(e.Payload[8:16]); got != 1+pass {
				t.Fatalf("channel seq: %d", got)
			}
			if got := binary.LittleEndian.Uint64(e.Payload[24:32]); got != uint64(i+1)+pass*2 {
				t.Fatalf("symbol seq: %d", got)
			}
		}
	}
}

func TestLiveLatencyExcludesSlowAndLateSubscribers(t *testing.T) {
	start := time.Now()
	recs := []*recorder{
		newRecorder(1, start.UnixNano(), start.UnixNano(), 60, true),
		newRecorder(1, start.UnixNano(), start.UnixNano(), 60, false),
		newRecorder(1, start.UnixNano(), start.UnixNano(), 60, false),
	}
	for i, rec := range recs {
		if err := rec.leaf[0].perChannel[gen.Trades].RecordValue(int64((i + 1) * 1000)); err != nil {
			t.Fatal(err)
		}
	}
	p := &gen.Profile{Minutes: 1}
	r := summarize(Options{SlowConsumer: 2, LateConsumer: 3}, p, start, start, start.Add(time.Minute), start.Add(time.Minute), nil, recs)
	if r.E2E.Count != 1 || r.E2E.P99 >= 2 {
		t.Fatalf("live latency includes slow/late: %+v", r.E2E)
	}
	if r.Consumer[1].E2E.Count != 1 || r.Consumer[2].E2E.Count != 1 {
		t.Fatalf("per-consumer latency missing: %+v", r.Consumer)
	}
}

func TestShardedRecorderCountsConcurrentSymbols(t *testing.T) {
	start := time.Now()
	r := newRecorder(16, start.UnixNano(), start.Add(-time.Second).UnixNano(), 60, false)
	var wg sync.WaitGroup
	for sym := 0; sym < 16; sym++ {
		wg.Add(1)
		go func(sym int) {
			defer wg.Done()
			for seq := 1; seq <= 100; seq++ {
				b := make([]byte, gen.HeaderLen)
				binary.LittleEndian.PutUint64(b[:8], uint64(start.UnixNano()))
				binary.LittleEndian.PutUint64(b[8:16], uint64(seq))
				binary.LittleEndian.PutUint32(b[16:20], uint32(sym))
				binary.LittleEndian.PutUint64(b[24:32], uint64(seq))
				r.handle(b)
			}
		}(sym)
	}
	wg.Wait()
	received, unique, _ := r.snapshot()
	if received != 1600 || unique != 1600 {
		t.Fatalf("received=%d unique=%d", received, unique)
	}
	baseline := newRecorder(16, start.UnixNano(), start.UnixNano(), 60, true)
	summary := summarize(Options{}, &gen.Profile{Minutes: 1}, start, start, start.Add(time.Minute), start.Add(time.Minute), nil, []*recorder{baseline, r})
	if summary.Consumer[1].Unique != 1600 || summary.Consumer[1].Reordered != 0 || summary.Consumer[1].E2E.Count != 1600 {
		t.Fatalf("bad merged result: %+v", summary.Consumer[1])
	}
}

// The timeline's per-second histograms stay within their bucket width (1/32) of the exact
// percentile, never report above the maximum, and merge across leaves exactly.
func TestSecHistQuantiles(t *testing.T) {
	for _, v := range []int64{1, 63, 64, 65, 127, 128, 1000, 123456, 600e6} {
		i := secBucket(v)
		if hi := secBucketValue(i); hi < v || (i > 0 && secBucketValue(i-1) >= v) {
			t.Fatalf("value %d: bucket %d spans (%d, %d]", v, i, secBucketValue(i-1), hi)
		}
		if i >= secBuckets {
			t.Fatalf("value %d: bucket %d out of range", v, i)
		}
	}
	var a, b secHist
	exact := newHist()
	for v := int64(1); v <= 100000; v += 7 {
		h := &a
		if v%3 == 0 {
			h = &b
		}
		h.count++
		h.record(v)
		_ = exact.RecordValue(v)
	}
	a.merge(&b)
	for _, q := range []float64{50, 99, 99.9} {
		got, want := float64(a.quantile(q)), float64(exact.ValueAtQuantile(q))
		if got < want*0.96 || got > want*1.04 {
			t.Fatalf("p%v: got %v want %v", q, got, want)
		}
	}
	// (exact, where HdrHistogram reports its bucket's highest equivalent value)
	if a.quantile(100) != 99996 || a.max != 99996 {
		t.Fatalf("max: %d %d", a.quantile(100), a.max)
	}
}

// Subscriber 0's timeline merges its leaves: the counts and the maximum of each second are exact.
func TestTimelineMergesLeaves(t *testing.T) {
	start := time.Now().UnixNano() - 5e9
	r := newRecorder(16, start, start, 60, true)
	for sym := 0; sym < 16; sym++ {
		b := make([]byte, gen.HeaderLen)
		binary.LittleEndian.PutUint64(b[:8], uint64(nowNs()-int64(sym+1)*1e6)) // sym+1 ms ago
		binary.LittleEndian.PutUint64(b[8:16], 1)
		binary.LittleEndian.PutUint32(b[16:20], uint32(sym))
		r.handle(b)
	}
	secs := r.mergedSeconds()
	var n, mx int64
	for _, s := range secs {
		n += s.count
		mx = max(mx, s.max)
	}
	if n != 16 || mx < 16000 || mx > 17000 {
		t.Fatalf("count=%d max=%dµs", n, mx)
	}
}

// Payloads carved from one slab cannot grow into each other.
func TestReplayPayloadsAreCapped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.mdb")
	f, _ := os.Create(path)
	f.WriteString(cacheMagic)
	for i := 0; i < 3; i++ {
		var header [17]byte
		binary.LittleEndian.PutUint32(header[13:], gen.HeaderLen)
		f.Write(header[:])
		p := make([]byte, gen.HeaderLen)
		binary.LittleEndian.PutUint64(p[8:16], uint64(i+1))
		f.Write(p)
	}
	f.Close()
	var maxima seqMax
	feed := make(chan []gen.Event, 1)
	if err := replayPass(context.Background(), path, feed, 0, &maxima); err != nil {
		t.Fatal(err)
	}
	evs := <-feed
	_ = append(evs[0].Payload, 0xff)
	if cap(evs[0].Payload) != gen.HeaderLen || evs[1].Payload[0] != 0 {
		t.Fatalf("payloads share capacity: cap=%d", cap(evs[0].Payload))
	}
}

// nowNs reads as unix nanoseconds and moves with the wall clock.
func TestNowNs(t *testing.T) {
	a, w, b := nowNs(), time.Now().UnixNano(), nowNs()
	if w < a-1e6 || w > b+1e6 {
		t.Fatalf("nowNs %d..%d, wall %d", a, b, w)
	}
}
