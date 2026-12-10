package bench

import (
	"encoding/binary"
	"math/bits"
	"sync"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

const (
	histMin = 1     // µs
	histMax = 600e6 // 10 minutes in µs
	histSig = 3     // significant digits
)

func newHist() *hdrhistogram.Histogram { return hdrhistogram.New(histMin, histMax, histSig) }

// recorderLeaves is how many independently locked shards (by symbol) a subscriber's recorder
// has: drivers deliver from several goroutines at once (a partition, stream or subscription
// each), and one lock per subscriber made them queue behind each other.
const recorderLeaves = 8

// recorder is what one subscriber saw: end-to-end latencies, and every (symbol, channel,
// sequence) once, so loss, duplicates and reordering are exact. Its state is split by symbol
// into leaves with a lock each; the result merges them.
type recorder struct {
	leaf         [recorderLeaves]*leaf
	start        int64 // unix ns of the run's second 0
	keepTimeline bool
}

// leaf holds the symbols i with i % recorderLeaves == its index.
type leaf struct {
	mu                sync.Mutex
	measureFrom       int64 // unix ns: messages intended before this are warm-up
	start             int64
	perChannel        [gen.NumChannels]*hdrhistogram.Histogram // measured window; merged for the total
	perSecond         []*secHist                               // [second of the run, by receive time]
	perMinute         []*hdrhistogram.Histogram                // [minute, by intended send time]
	seen              [][]uint64                               // [sym*NumChannels+ch] bitset of sequences
	maxSeq            []uint64
	maxSymbolSeq      []uint64 // [sym]: across every feed handler
	maxFeedSeq        []uint64 // [sym*MaxFeeds+feed]: within one feed handler (one publisher)
	strictSymbolOrder bool
	received          int64
	unique            int64
	duplicates        int64
	reordered         int64 // within one publisher: behind a later message of its symbol (and channel, unless strict)
	reorderedAcross   int64 // strict symbol order only: behind a later message of its symbol from any publisher
	malformed         int64
	bytes             int64
	lastReceive       int64 // unix ns
	keepTimeline      bool
	sample            uint64 // record latency for 1 message in sample (by sequence number); 0 or 1: all
}

func newRecorder(symbols int, start, measureFrom int64, seconds int, timeline bool) *recorder {
	r := &recorder{start: start, keepTimeline: timeline}
	for i := range r.leaf {
		l := &leaf{
			measureFrom:  measureFrom,
			start:        start,
			seen:         make([][]uint64, symbols*int(gen.NumChannels)),
			maxSeq:       make([]uint64, symbols*int(gen.NumChannels)),
			maxSymbolSeq: make([]uint64, symbols),
			maxFeedSeq:   make([]uint64, symbols*gen.MaxFeeds),
			keepTimeline: timeline,
			lastReceive:  start,
		}
		for c := range l.perChannel {
			l.perChannel[c] = newHist()
		}
		if timeline {
			l.perSecond = make([]*secHist, seconds+600)
			l.perMinute = make([]*hdrhistogram.Histogram, seconds/60+2)
		}
		r.leaf[i] = l
	}
	return r
}

func (r *recorder) leaves() []*leaf { return r.leaf[:] }

// setStrict checks order per symbol across channels (the unified layout).
func (r *recorder) setStrict() {
	for _, l := range r.leaf {
		l.strictSymbolOrder = true
	}
}

// handle records one delivered message. The receive time is read first, before any lock, so
// waiting for a leaf never counts as latency.
func (r *recorder) handle(v []byte) {
	now := nowNs()
	sent, seq, sym, ch, ok := gen.ParseHeader(v)
	if !ok {
		return // the drivers' readiness probes ("warmup")
	}
	// Invalid symbol values land in one leaf, which counts them as malformed.
	r.leaf[uint32(sym)%recorderLeaves].record(v, now, sent, seq, sym, ch)
}

func (l *leaf) record(v []byte, now, sent int64, seq uint64, sym int32, ch gen.Channel) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.received++
	l.bytes += int64(len(v))
	l.lastReceive = now
	k := int(sym)*int(gen.NumChannels) + int(ch)
	if ch >= gen.NumChannels || k < 0 || k >= len(l.seen) || seq == 0 {
		l.malformed++
		return
	}
	if l.strictSymbolOrder && binary.LittleEndian.Uint64(v[24:32]) == 0 {
		l.malformed++
		return
	}
	word, bit := seq/64, uint64(1)<<(seq%64)
	bs := l.seen[k]
	if uint64(len(bs)) <= word {
		n := max(uint64(len(bs))*2, word+64)
		grown := make([]uint64, n)
		copy(grown, bs)
		bs = grown
		l.seen[k] = bs
	}
	if bs[word]&bit != 0 {
		l.duplicates++
		return
	}
	bs[word] |= bit
	l.unique++
	if l.strictSymbolOrder {
		// Order per publisher (one feed handler's copies: one writer for every driver) is
		// what every system promises; order across publishers only those with one sequence
		// per stream. With one feed handler the two are the same.
		allSeq := binary.LittleEndian.Uint64(v[24:32])
		f := int(sym)*gen.MaxFeeds + int(v[gen.FeedOffset]%gen.MaxFeeds)
		if allSeq < l.maxFeedSeq[f] {
			l.reordered++
		} else {
			l.maxFeedSeq[f] = allSeq
		}
		if allSeq < l.maxSymbolSeq[sym] {
			l.reorderedAcross++
		} else {
			l.maxSymbolSeq[sym] = allSeq
		}
	} else if seq < l.maxSeq[k] {
		l.reordered++
	} else {
		l.maxSeq[k] = seq
	}
	var sh *secHist
	if l.keepTimeline {
		if sec := int((now - l.start) / 1e9); sec >= 0 && sec < len(l.perSecond) {
			if sh = l.perSecond[sec]; sh == nil {
				sh = &secHist{}
				l.perSecond[sec] = sh
			}
			sh.count++
		}
	}
	if l.sample > 1 && seq%l.sample != 0 {
		return
	}
	lat := min(max(1, (now-sent)/1e3), histMax)
	if sent >= l.measureFrom {
		_ = l.perChannel[ch].RecordValue(lat)
	}
	if !l.keepTimeline {
		return
	}
	if m := int((sent - l.start) / 60e9); m >= 0 && m < len(l.perMinute) {
		if l.perMinute[m] == nil {
			l.perMinute[m] = newHist()
		}
		_ = l.perMinute[m].RecordValue(lat)
	}
	if sh != nil {
		sh.record(lat)
	}
}

func (r *recorder) snapshot() (received, unique int64, last int64) {
	for _, l := range r.leaf {
		l.mu.Lock()
		received += l.received
		unique += l.unique
		last = max(last, l.lastReceive)
		l.mu.Unlock()
	}
	return
}

// secHist is one second's latencies in one leaf, for the timeline: log-linear buckets of
// 1/32 (about 3%) of their value above 64 µs and exact below, about 3.4 KB, merged across
// leaves when the result is made. (A full histogram per second and leaf would hold ~250 KB.)
type secHist struct {
	count   int64 // delivered in this second (sampled or not)
	samples int64
	max     int64
	buckets [secBuckets]uint32
}

const secBuckets = 64 + 25*32

func secBucket(v int64) int {
	if v < 64 {
		return int(v)
	}
	e := bits.Len64(uint64(v)) - 6 // v >> e is in [32, 64)
	return 64 + (e-1)*32 + int(v>>e) - 32
}

// secBucketValue is the highest value of bucket i (what a percentile reports, as HdrHistogram).
func secBucketValue(i int) int64 {
	if i < 64 {
		return int64(i)
	}
	e := (i-64)/32 + 1
	m := int64((i-64)%32 + 32)
	return (m+1)<<e - 1
}

func (h *secHist) record(v int64) {
	h.samples++
	h.max = max(h.max, v)
	h.buckets[secBucket(v)]++
}

func (h *secHist) merge(o *secHist) {
	h.count += o.count
	h.samples += o.samples
	h.max = max(h.max, o.max)
	for i, n := range o.buckets {
		h.buckets[i] += n
	}
}

// quantile returns the value at quantile q (0..100) in µs, never above the maximum seen.
func (h *secHist) quantile(q float64) int64 {
	if h.samples == 0 {
		return 0
	}
	want := int64(float64(h.samples)*q/100 + 0.5)
	want = max(1, want)
	var seen int64
	for i, n := range h.buckets {
		seen += int64(n)
		if seen >= want {
			return min(secBucketValue(i), h.max)
		}
	}
	return h.max
}

// shardStats is what one publisher saw. The pacer's own fields (sent, bytes, perSec, late) are
// written only by the pacer goroutine and read after it has finished; the acknowledgement fields
// are written by the clients' callbacks under mu.
type shardStats struct {
	// pacer-owned
	late   *hdrhistogram.Histogram // intended send -> handed to the client
	sent   int64
	bytes  int64
	perSec []int64 // sent per second of the run

	mu         sync.Mutex
	ack        *hdrhistogram.Histogram // send -> ack (measured window)
	acked      int64
	failed     int64
	ackSec     []int64 // acknowledged per second of the run (by ack time)
	ackedBytes int64
	firstErr   error
}

func newShardStats(seconds int) *shardStats {
	return &shardStats{ack: newHist(), late: newHist(), perSec: make([]int64, seconds+600), ackSec: make([]int64, seconds+600)}
}
