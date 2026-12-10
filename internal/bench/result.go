package bench

import (
	"math"
	"sort"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

// Result is one run, as written to results/<system>.json.
type Result struct {
	System                string            `json:"system"`
	Label                 string            `json:"label"`
	Profile               string            `json:"profile"`
	StartedAt             time.Time         `json:"started_at"`
	Symbols               int               `json:"symbols"`
	Partitions            int               `json:"partitions"`
	Shards                int               `json:"producer_shards"`
	Consumers             int               `json:"consumers"`
	Scale                 float64           `json:"scale"`
	WarmupSec             int               `json:"warmup_s"`
	MeasuredSec           int               `json:"measured_s"`
	DrainSec              float64           `json:"drain_s"`
	Options               map[string]string `json:"options,omitempty"`
	BatchingPolicyVersion int               `json:"batching_policy_version"`
	Unified               bool              `json:"unified"`
	PayloadFormat         string            `json:"payload_format"`
	SlowConsumer          int               `json:"slow_consumer,omitempty"`
	SlowDelayNS           int64             `json:"slow_delay_ns,omitempty"`
	LateConsumer          int               `json:"late_consumer,omitempty"`
	LateAfterNS           int64             `json:"late_after_ns,omitempty"`

	Sent       int64   `json:"sent"`
	SentBytes  int64   `json:"sent_bytes"`
	Acked      int64   `json:"acked"`
	Failed     int64   `json:"failed"`
	FirstError string  `json:"first_error,omitempty"`
	AvgRate    float64 `json:"avg_msgs_per_s"`
	PeakRate   int64   `json:"peak_msgs_per_s"` // busiest second, as scheduled
	AvgMBps    float64 `json:"avg_mb_per_s"`

	// Mode is "replay" (on schedule) or "saturate" (as fast as the system takes it).
	Mode     string `json:"mode"`
	InFlight int    `json:"in_flight,omitempty"`
	// DupFeeds is how many feed handlers publish every message (2: each message is sent twice,
	// with the same dedup id, and the system is expected to keep one).
	DupFeeds int `json:"dup_feeds,omitempty"`
	// Throughput over the measured window, per second: sent, acknowledged by the system, and
	// delivered to subscriber 0.
	Throughput Throughput `json:"throughput"`

	// End to end: intended send time -> consumer received, over the measured window, all
	// consumers merged.
	E2E        Percentiles            `json:"e2e"`
	E2EChannel map[string]Percentiles `json:"e2e_by_channel"`
	// Busiest measured minute (by scheduled messages): end to end of consumer 0 in it.
	PeakMinute    int         `json:"peak_minute"`
	E2EPeakMinute Percentiles `json:"e2e_peak_minute"`
	// Intended send time -> broker ack.
	Ack Percentiles `json:"ack"`
	// Intended send time -> handed to the client library (the harness's own lateness, and
	// any back-pressure the client applies).
	SendLateness Percentiles `json:"send_lateness"`

	Consumer []ConsumerResult `json:"consumer"`
	Timeline []Second         `json:"timeline"`
	Minutes  []Minute         `json:"minutes"`

	// Filled in by scripts/run.sh from the containers' cgroups.
	Resources map[string]any `json:"resources,omitempty"`
}

// Throughput is messages (and MB) per second over the measured window.
type Throughput struct {
	Sent          float64 `json:"sent_per_s"`
	Acked         float64 `json:"acked_per_s"`
	Delivered     float64 `json:"delivered_per_s"` // to subscriber 0
	AckedMBps     float64 `json:"acked_mb_per_s"`
	DeliveredPeak int64   `json:"delivered_peak_per_s"` // busiest second
	AckedPeak     int64   `json:"acked_peak_per_s"`
	AckedMin      int64   `json:"acked_min_per_s"` // quietest second of the window
	// Steadiness over the window: acknowledged per second over 10-second windows, its 5th
	// percentile (a sustained floor) and coefficient of variation per second.
	Acked10sP5 float64 `json:"acked_10s_p5_per_s"`
	AckedCV    float64 `json:"acked_cv"`
	// With duplicated feed handlers: unique messages acknowledged per second (copies / feeds).
	UniqueAcked float64 `json:"unique_acked_per_s,omitempty"`
}

// ConsumerResult is what one subscriber saw over the whole run.
type ConsumerResult struct {
	Received   int64 `json:"received"`
	Unique     int64 `json:"unique"`
	Missing    int64 `json:"missing"` // acked but never received
	Duplicates int64 `json:"duplicates"`
	Reordered  int64 `json:"reordered"` // arrived after a later message of its symbol and channel (unified: of its symbol) from the same publisher
	// unified topics only: arrived after a later message of its symbol from any publisher. Equal to
	// Reordered with one feed handler; with duplicate feeds it tests a total order per stream,
	// which not every system promises (Leader0 orders per writer only)
	ReorderedAcrossFeeds int64       `json:"reordered_across_feeds,omitempty"`
	Malformed            int64       `json:"malformed"`
	E2E                  Percentiles `json:"e2e"`
}

// Second is one second of the run: scheduled sends, consumer 0's receives and latency.
type Second struct {
	T        int     `json:"t"`
	Sent     int64   `json:"sent"`
	Received int64   `json:"recv"`
	Acked    int64   `json:"acked"` // acknowledgements in this second (saturation runs)
	P50      float64 `json:"p50_ms"`
	P99      float64 `json:"p99_ms"`
	Max      float64 `json:"max_ms"`
}

// Minute is one minute of the run by intended send time.
type Minute struct {
	M    int     `json:"m"`
	Sent int64   `json:"sent"`
	P50  float64 `json:"p50_ms"`
	P99  float64 `json:"p99_ms"`
	P999 float64 `json:"p999_ms"`
	Max  float64 `json:"max_ms"`
}

func summarize(o Options, p *gen.Profile, start, measureFrom, end, drained time.Time,
	stats []*shardStats, recs []*recorder) *Result {
	seconds := p.TotalMinutes() * 60
	r := &Result{
		System: o.System, Label: o.Label, Profile: p.Name, StartedAt: start.UTC(),
		Symbols: len(p.Symbols), Partitions: o.Driver.Partitions, Shards: o.Shards, Consumers: o.Consumers,
		Scale: o.Scale, WarmupSec: p.WarmupMinutes * 60, MeasuredSec: p.Minutes * 60,
		DrainSec: math.Round(drained.Sub(end).Seconds()*10) / 10, Options: o.Driver.Options,
		BatchingPolicyVersion: 3, // 3: franz-go honours batch_records (vendored fork)
		Unified:               o.Unified, PayloadFormat: o.PayloadFormat,
		SlowConsumer: o.SlowConsumer, SlowDelayNS: int64(o.SlowDelay), LateConsumer: o.LateConsumer, LateAfterNS: int64(o.LateAfter),
		E2EChannel: map[string]Percentiles{},
	}
	timeline := recs[0].mergedSeconds()
	ack, late := newHist(), newHist()
	perSec := make([]int64, seconds)
	ackSec := make([]int64, seconds)
	var ackedBytes int64
	for _, s := range stats {
		s.mu.Lock()
		r.Sent += s.sent
		r.SentBytes += s.bytes
		r.Acked += s.acked
		r.Failed += s.failed
		if s.firstErr != nil && r.FirstError == "" {
			r.FirstError = s.firstErr.Error()
		}
		ack.Merge(s.ack)
		late.Merge(s.late)
		for i := range perSec {
			perSec[i] += s.perSec[i]
			ackSec[i] += s.ackSec[i]
		}
		ackedBytes += s.ackedBytes
		s.mu.Unlock()
	}
	r.Ack, r.SendLateness = pct(ack), pct(late)
	var measured int64
	for i, n := range perSec {
		if i >= r.WarmupSec {
			measured += n
		}
		r.PeakRate = max(r.PeakRate, n)
	}
	r.AvgRate = math.Round(float64(measured) / float64(r.MeasuredSec))
	r.AvgMBps = math.Round(float64(r.SentBytes)/float64(seconds)/1e6*100) / 100
	r.Mode = "replay"
	if o.Saturate {
		r.Mode, r.InFlight = "saturate", o.InFlight
	}
	w0, w1 := r.WarmupSec, min(seconds, r.WarmupSec+r.MeasuredSec)
	var sentW, ackW, delW int64
	r.Throughput.AckedMin = -1
	for i := w0; i < w1; i++ {
		sentW += perSec[i]
		ackW += ackSec[i]
		r.Throughput.AckedPeak = max(r.Throughput.AckedPeak, ackSec[i])
		if r.Throughput.AckedMin < 0 || ackSec[i] < r.Throughput.AckedMin {
			r.Throughput.AckedMin = ackSec[i]
		}
		if i < len(timeline) {
			n := timeline[i].count
			delW += n
			r.Throughput.DeliveredPeak = max(r.Throughput.DeliveredPeak, n)
		}
	}
	if span := float64(w1 - w0); span > 0 {
		r.Throughput.Sent = math.Round(float64(sentW) / span)
		r.Throughput.Acked = math.Round(float64(ackW) / span)
		r.Throughput.Delivered = math.Round(float64(delW) / span)
		if r.Acked > 0 {
			// bytes acknowledged in the window, at the run's average acknowledged message size
			r.Throughput.AckedMBps = math.Round(float64(ackW)*float64(r.SentBytes)/float64(max(1, r.Sent))/span/1e6*100) / 100
		}
	}
	_ = ackedBytes
	if span := w1 - w0; span >= 10 {
		var wins []float64
		for i := w0; i+10 <= w1; i++ {
			var n int64
			for j := i; j < i+10; j++ {
				n += ackSec[j]
			}
			wins = append(wins, float64(n)/10)
		}
		sort.Float64s(wins)
		r.Throughput.Acked10sP5 = math.Round(wins[len(wins)*5/100])
		mean := float64(ackW) / float64(span)
		var ss float64
		for i := w0; i < w1; i++ {
			d := float64(ackSec[i]) - mean
			ss += d * d
		}
		if mean > 0 {
			r.Throughput.AckedCV = math.Round(math.Sqrt(ss/float64(span))/mean*1000) / 1000
		}
	}
	if o.DupFeeds > 1 {
		r.DupFeeds = o.DupFeeds
		r.Throughput.UniqueAcked = math.Round(r.Throughput.Acked / float64(o.DupFeeds))
	}

	all := newHist()
	var chans [gen.NumChannels]*hdrhistogram.Histogram
	for i := range chans {
		chans[i] = newHist()
	}
	for idx, rec := range recs {
		consumerHist := newHist()
		var consumer ConsumerResult
		for _, leaf := range rec.leaves() {
			leaf.mu.Lock()
			for i := range chans {
				consumerHist.Merge(leaf.perChannel[i])
				if idx+1 != o.SlowConsumer && idx+1 != o.LateConsumer {
					all.Merge(leaf.perChannel[i])
					chans[i].Merge(leaf.perChannel[i])
				}
			}
			consumer.Received += leaf.received
			consumer.Unique += leaf.unique
			consumer.Duplicates += leaf.duplicates
			consumer.Reordered += leaf.reordered
			consumer.ReorderedAcrossFeeds += leaf.reorderedAcross
			consumer.Malformed += leaf.malformed
			leaf.mu.Unlock()
		}
		consumer.Missing = max(0, r.Acked/int64(max(1, o.DupFeeds))-consumer.Unique)
		consumer.E2E = pct(consumerHist)
		r.Consumer = append(r.Consumer, consumer)
	}
	r.E2E = pct(all)
	for i := range chans {
		r.E2EChannel[gen.Channel(i).String()] = pct(chans[i])
	}

	for sec := 0; sec < seconds+int(r.DrainSec)+1 && sec < len(timeline); sec++ {
		st := Second{T: sec}
		if sec < len(perSec) {
			st.Sent, st.Acked = perSec[sec], ackSec[sec]
		}
		h := &timeline[sec]
		ms := func(v int64) float64 { return math.Round(float64(v)) / 1e3 }
		st.Received, st.P50, st.P99, st.Max = h.count, ms(h.quantile(50)), ms(h.quantile(99)), ms(h.max)
		r.Timeline = append(r.Timeline, st)
	}
	perMinute := recs[0].mergedMinutes()
	best := int64(-1)
	for m := 0; m < p.TotalMinutes(); m++ {
		var n int64
		for s := m * 60; s < (m+1)*60; s++ {
			n += perSec[s]
		}
		mi := Minute{M: m, Sent: n}
		if h := perMinute[m]; h != nil {
			ps := pct(h)
			mi.P50, mi.P99, mi.P999, mi.Max = ps.P50, ps.P99, ps.P999, ps.Max
			if m >= p.WarmupMinutes && n > best {
				best, r.PeakMinute, r.E2EPeakMinute = n, m, ps
			}
		}
		r.Minutes = append(r.Minutes, mi)
	}
	return r
}

// mergedSeconds is the timeline recorder's seconds, every leaf merged.
func (r *recorder) mergedSeconds() []secHist {
	var out []secHist
	for _, l := range r.leaf {
		l.mu.Lock()
		if out == nil {
			out = make([]secHist, len(l.perSecond))
		}
		for i, h := range l.perSecond {
			if h != nil {
				out[i].merge(h)
			}
		}
		l.mu.Unlock()
	}
	return out
}

// mergedMinutes is the timeline recorder's minutes, every leaf merged (nil where none).
func (r *recorder) mergedMinutes() []*hdrhistogram.Histogram {
	var out []*hdrhistogram.Histogram
	for _, l := range r.leaf {
		l.mu.Lock()
		if out == nil {
			out = make([]*hdrhistogram.Histogram, len(l.perMinute))
		}
		for i, h := range l.perMinute {
			if h != nil {
				if out[i] == nil {
					out[i] = newHist()
				}
				out[i].Merge(h)
			}
		}
		l.mu.Unlock()
	}
	return out
}
