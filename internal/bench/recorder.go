package bench

import (
	"encoding/binary"
	"sync"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

const (
	histMin = 1     // µs
	histMax = 600e6 // 10 minutes in µs
	histSig = 3     // significant digits
)

func newHist() *hdrhistogram.Histogram { return hdrhistogram.New(histMin, histMax, histSig) }

// recorder is what one consumer saw: end-to-end latencies, and every (symbol, channel,
// sequence) once, so loss, duplicates and reordering are exact.
type recorder struct {
	children          []*recorder // non-timeline subscribers: symbols are sharded across locks
	mu                sync.Mutex
	measureFrom       int64 // unix ns: messages intended before this are warm-up
	start             int64
	all               *hdrhistogram.Histogram
	perChannel        [gen.NumChannels]*hdrhistogram.Histogram
	perSecond         []secondStats           // index: second of the run (by receive time)
	cur               *hdrhistogram.Histogram // the current second's latencies
	curSec            int
	perMinute         []*hdrhistogram.Histogram // by intended send time
	seen              [][]uint64                // [sym*NumChannels+ch] bitset of sequences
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
	lastReceive       time.Time
	keepTimeline      bool
	sample            uint64 // record latency for 1 message in sample (by sequence number); 0 or 1: all
}

func newShardedRecorder(symbols int, start, measureFrom time.Time, seconds int) *recorder {
	r := newRecorder(symbols, start, measureFrom, seconds, false)
	for i := 0; i < 8; i++ {
		r.children = append(r.children, newRecorder(symbols, start, measureFrom, seconds, false))
	}
	return r
}

func (r *recorder) leaves() []*recorder {
	if len(r.children) == 0 {
		return []*recorder{r}
	}
	return r.children
}

// secondStats summarises one second (a full histogram per second would hold ~250 KB each).
type secondStats struct {
	count         int64
	p50, p99, max float64
}

func newRecorder(symbols int, start, measureFrom time.Time, seconds int, timeline bool) *recorder {
	r := &recorder{
		measureFrom:  measureFrom.UnixNano(),
		start:        start.UnixNano(),
		all:          newHist(),
		seen:         make([][]uint64, symbols*int(gen.NumChannels)),
		maxSeq:       make([]uint64, symbols*int(gen.NumChannels)),
		maxSymbolSeq: make([]uint64, symbols),
		maxFeedSeq:   make([]uint64, symbols*gen.MaxFeeds),
		perSecond:    make([]secondStats, seconds+600),
		curSec:       -1,
		perMinute:    make([]*hdrhistogram.Histogram, seconds/60+2),
		keepTimeline: timeline,
		lastReceive:  start,
	}
	for i := range r.perChannel {
		r.perChannel[i] = newHist()
	}
	return r
}

func (r *recorder) handle(v []byte) {
	if len(r.children) > 0 {
		_, _, sym, _, ok := gen.ParseHeader(v)
		if !ok {
			return
		}
		// Invalid symbol values are sent to one shard, which counts them as malformed.
		index := uint32(sym) % uint32(len(r.children))
		r.children[index].handle(v)
		return
	}
	now := time.Now()
	sent, seq, sym, ch, ok := gen.ParseHeader(v)
	if !ok {
		return // the drivers' readiness probes ("warmup")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.received++
	r.bytes += int64(len(v))
	r.lastReceive = now
	k := int(sym)*int(gen.NumChannels) + int(ch)
	if !ok || ch >= gen.NumChannels || k < 0 || k >= len(r.seen) || seq == 0 {
		r.malformed++
		return
	}
	if r.strictSymbolOrder && binary.LittleEndian.Uint64(v[24:32]) == 0 {
		r.malformed++
		return
	}
	word, bit := seq/64, uint64(1)<<(seq%64)
	bs := r.seen[k]
	for uint64(len(bs)) <= word {
		bs = append(bs, make([]uint64, len(bs)+64)...)
	}
	r.seen[k] = bs
	if bs[word]&bit != 0 {
		r.duplicates++
		return
	}
	bs[word] |= bit
	r.unique++
	if r.strictSymbolOrder {
		// Order per publisher (one feed handler's copies: one writer for every driver) is
		// what every system promises; order across publishers only those with one sequence
		// per stream. With one feed handler the two are the same.
		allSeq := binary.LittleEndian.Uint64(v[24:32])
		f := int(sym)*gen.MaxFeeds + int(v[gen.FeedOffset]%gen.MaxFeeds)
		if allSeq < r.maxFeedSeq[f] {
			r.reordered++
		} else {
			r.maxFeedSeq[f] = allSeq
		}
		if allSeq < r.maxSymbolSeq[sym] {
			r.reorderedAcross++
		} else {
			r.maxSymbolSeq[sym] = allSeq
		}
	} else if seq < r.maxSeq[k] {
		r.reordered++
	} else {
		r.maxSeq[k] = seq
	}
	sec := int((now.UnixNano() - r.start) / 1e9)
	if r.keepTimeline && sec >= 0 && sec < len(r.perSecond) {
		if sec != r.curSec {
			r.rollSecond()
			r.curSec = sec
		}
		r.perSecond[sec].count++
	}
	if r.sample > 1 && seq%r.sample != 0 {
		return
	}
	lat := max(1, (now.UnixNano()-sent)/1e3)
	if sent >= r.measureFrom {
		_ = r.all.RecordValue(min(lat, histMax))
		_ = r.perChannel[ch].RecordValue(min(lat, histMax))
	}
	if !r.keepTimeline {
		return
	}
	if m := int((sent - r.start) / 60e9); m >= 0 && m < len(r.perMinute) {
		if r.perMinute[m] == nil {
			r.perMinute[m] = newHist()
		}
		_ = r.perMinute[m].RecordValue(min(lat, histMax))
	}
	if sec >= 0 && sec < len(r.perSecond) {
		_ = r.cur.RecordValue(min(lat, histMax))
	}
}

// rollSecond summarises the current second into perSecond and starts the next.
func (r *recorder) rollSecond() {
	if r.cur == nil {
		r.cur = newHist()
		return
	}
	if r.curSec >= 0 && r.cur.TotalCount() > 0 {
		ps := pct(r.cur)
		ss := &r.perSecond[r.curSec]
		ss.p50, ss.p99, ss.max = ps.P50, ps.P99, ps.Max
	}
	r.cur.Reset()
}

func (r *recorder) snapshot() (received, unique int64, last time.Time) {
	if len(r.children) > 0 {
		for _, child := range r.children {
			n, u, t := child.snapshot()
			received += n
			unique += u
			if t.After(last) {
				last = t
			}
		}
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.received, r.unique, r.lastReceive
}

// shardStats is what one publisher saw.
type shardStats struct {
	mu         sync.Mutex
	ack        *hdrhistogram.Histogram // send -> ack (measured window)
	late       *hdrhistogram.Histogram // intended send -> handed to the client
	sent       int64
	acked      int64
	failed     int64
	bytes      int64
	perSec     []int64 // sent per second of the run
	ackSec     []int64 // acknowledged per second of the run (by ack time)
	ackedBytes int64
	firstErr   error
}

// countAck counts an acknowledgement in its second (the caller holds mu).
func (s *shardStats) countAck(t0 int64) {
	if i := int((time.Now().UnixNano() - t0) / 1e9); i >= 0 && i < len(s.ackSec) {
		s.ackSec[i]++
	}
}

func newShardStats(seconds int) *shardStats {
	return &shardStats{ack: newHist(), late: newHist(), perSec: make([]int64, seconds+600), ackSec: make([]int64, seconds+600)}
}
