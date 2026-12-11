package gen

import (
	"cmp"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
)

// Channel is a market-data channel; each is one topic.
type Channel uint8

const (
	Trades Channel = iota
	Quotes
	L2
	NumChannels
)

var channelNames = [...]string{"trades", "quotes", "l2"}

func (c Channel) String() string { return channelNames[c] }

// HeaderLen is the size of the benchmark header in front of every payload:
//
//	[0:8)   intended send time, unix ns (filled in by the runner)
//	[8:16)  sequence number within (symbol, channel), from 1
//	[16:20) symbol index
//	[20]    channel
//	[21]    feed handler that published this copy (0, or 0..n-1 with duplicate feeds; not
//	        part of the dedup id, which is [8:21))
//	[22:24) zero
//	[24:32) sequence number within the symbol across all channels
//
// The rest of the payload is the message as an exchange feed would carry it (Binance-style JSON).
const HeaderLen = 32

// FeedOffset is the header byte naming the feed handler that published a copy.
const FeedOffset = 21

// MaxFeeds is how many duplicate feed handlers the header and the order checks support.
const MaxFeeds = 8

// Event is one message to publish.
type Event struct {
	At      int64 // intended send time, ns since the start of the run
	Sym     int32
	Ch      Channel
	Payload []byte // HeaderLen bytes of header, then the JSON body
}

// SetSendTime writes the intended send time into the header.
func SetSendTime(p []byte, unixNs int64) { binary.LittleEndian.PutUint64(p[0:8], uint64(unixNs)) }

// ParseHeader reads a header.
func ParseHeader(p []byte) (sendNs int64, seq uint64, sym int32, ch Channel, ok bool) {
	if len(p) < HeaderLen {
		return 0, 0, 0, 0, false
	}
	return int64(binary.LittleEndian.Uint64(p[0:8])), binary.LittleEndian.Uint64(p[8:16]),
		int32(binary.LittleEndian.Uint32(p[16:20])), Channel(p[20]), true
}

// Generator produces the events of one shard of the symbols (symbol i belongs to shard
// i % shards), one second at a time, in time order.
type Generator struct {
	p     *Profile
	scale float64
	rng   *rand.Rand
	syms  []*symState
	bySym map[int32]*symState
	// the market-wide burst factor of the current minute, shared by every symbol
	marketMinute int
	marketZ      [binsPerMinute]float64
	fills        hist
	levels       hist
	offset       hist
	spread       hist
	slice        int // next slice to generate
	total        int // slices in the run
	compact      bool
}

// SetCompact encodes trade and quote values as four little-endian 64-bit
// fields; depth updates retain their variable-length JSON representation.
func (g *Generator) SetCompact(on bool) { g.compact = on }

// SliceNs is how much time Next generates at once.
const SliceNs = 100e6

const slicesPerSec = int(1e9 / SliceNs)

// binsPerMinute is the number of burst bins (one per slice) in a minute.
const binsPerMinute = 60 * slicesPerSec

type symState struct {
	idx      int32
	name     string
	tick     float64
	priceDec int
	qtyDec   int
	seq      [NumChannels]uint64
	allSeq   uint64
	tradeID  int64
	updateID int64
	// the current minute's price path and second weights
	minute         int
	t1, t2         float64 // seconds of the path's turning points
	o, x, y, c     float64
	weights        [binsPerMinute]float64
	tradesPerEvent float64
	l2Phase        float64 // offset of this symbol's L2 cadence within its interval, 0..1
}

// New makes the generator of one shard. scale multiplies every rate.
func New(p *Profile, shard, shards int, scale float64, seed uint64) *Generator {
	g := &Generator{
		p:            p,
		scale:        scale,
		rng:          rand.New(rand.NewPCG(seed, uint64(shard)*0x9e3779b97f4a7c15+1)),
		fills:        newHist(p.Trade.FillsHist, 1),
		levels:       newHist(p.Book.LevelsHist, 5),
		offset:       newHist(p.Book.OffsetHist, 0),
		spread:       newHist(p.Book.SpreadTicksHist, 1),
		total:        p.TotalMinutes() * 60 * slicesPerSec,
		bySym:        map[int32]*symState{},
		marketMinute: -1,
	}
	for i, s := range p.Symbols {
		if i%shards != shard {
			continue
		}
		price := s.bars[0].o
		// quantity step: 0.001 BTC, 0.01 ETH, 0.1 SOL, 1 DOGE
		qd := max(0, min(3, int(math.Ceil(math.Log10(price)))-2))
		g.syms = append(g.syms, &symState{
			idx: int32(i), name: s.Symbol, tick: math.Pow10(-s.PriceDecimals), priceDec: s.PriceDecimals,
			qtyDec: qd, minute: -1, l2Phase: g.rng.Float64(), tradeID: 5_000_000_000 + int64(i)*1_000_000_000, updateID: 9_000_000_000_000,
		})
	}
	for _, st := range g.syms {
		g.bySym[st.idx] = st
	}
	return g
}

// Next returns the events of the next 100 ms in time order, or false at the end.
func (g *Generator) Next() ([]Event, bool) {
	if g.slice >= g.total {
		return nil, false
	}
	sl := g.slice
	g.slice++
	minute := sl / slicesPerSec / 60
	var evs []Event
	for _, s := range g.syms {
		if s.minute != minute {
			g.newMinute(s, minute)
		}
		evs = g.symbolSlice(s, sl, evs)
	}
	evs = sortByTime(evs)
	// sequence numbers in publish order
	for i := range evs {
		e := &evs[i]
		st := g.bySym[e.Sym]
		st.seq[e.Ch]++
		st.allSeq++
		binary.LittleEndian.PutUint64(e.Payload[8:16], st.seq[e.Ch])
		binary.LittleEndian.PutUint64(e.Payload[24:32], st.allSeq)
	}
	return evs, true
}

// sortByTime orders events by time, ties in their original order: the order of a stable sort
// (so every cache file is byte-identical to sort.SliceStable's), but by sorting small (time,
// position) keys with pdqsort, O(n log n), instead of moving 40-byte events in an in-place
// stable merge, O(n log² n), which was half the generator's time.
func sortByTime(evs []Event) []Event {
	if slices.IsSortedFunc(evs, func(a, b Event) int { return cmp.Compare(a.At, b.At) }) {
		return evs
	}
	type key struct {
		at int64
		i  int32
	}
	keys := make([]key, len(evs))
	for i := range evs {
		keys[i] = key{evs[i].At, int32(i)}
	}
	slices.SortFunc(keys, func(a, b key) int {
		if c := cmp.Compare(a.at, b.at); c != 0 {
			return c
		}
		return cmp.Compare(a.i, b.i)
	})
	out := make([]Event, len(evs))
	for j, k := range keys {
		out[j] = evs[k.i]
	}
	return out
}

func (g *Generator) newMinute(s *symState, minute int) {
	b := g.p.Symbols[s.idx].bars[minute]
	s.minute = minute
	s.o, s.c = b.o, b.c
	if g.rng.Float64() < 0.5 {
		s.x, s.y = b.h, b.l
	} else {
		s.x, s.y = b.l, b.h
	}
	t1, t2 := g.rng.Float64()*60, g.rng.Float64()*60
	s.t1, s.t2 = min(t1, t2), max(t1, t2)
	if g.marketMinute != minute {
		g.marketMinute = minute
		for i := range g.marketZ {
			g.marketZ[i] = g.rng.NormFloat64()
		}
	}
	sd, rho := g.p.Trade.Burst.LogSD, g.p.Trade.Burst.MarketCorr
	cm, ci := math.Sqrt(rho), math.Sqrt(1-rho)
	sum := 0.0
	for i := range s.weights {
		s.weights[i] = math.Exp(sd * (cm*g.marketZ[i] + ci*g.rng.NormFloat64()))
		sum += s.weights[i]
	}
	for i := range s.weights {
		s.weights[i] *= float64(binsPerMinute) / sum
	}
	s.tradesPerEvent = max(1, g.fills.mean())
}

// mid is the price path at second t of the minute: open -> high/low -> low/high -> close.
func (s *symState) mid(t float64) float64 {
	lerp := func(a, b, t0, t1 float64) float64 {
		if t1 <= t0 {
			return b
		}
		return a + (b-a)*(t-t0)/(t1-t0)
	}
	switch {
	case t < s.t1:
		return lerp(s.o, s.x, 0, s.t1)
	case t < s.t2:
		return lerp(s.x, s.y, s.t1, s.t2)
	default:
		return lerp(s.y, s.c, s.t2, 60)
	}
}

func (g *Generator) poisson(lambda float64) int {
	if lambda <= 0 {
		return 0
	}
	if lambda > 40 {
		return max(0, int(math.Round(lambda+math.Sqrt(lambda)*g.rng.NormFloat64())))
	}
	l, k, p := math.Exp(-lambda), 0, 1.0
	for {
		p *= g.rng.Float64()
		if p <= l {
			return k
		}
		k++
	}
}

func (g *Generator) symbolSlice(s *symState, sl int, evs []Event) []Event {
	sec := sl / slicesPerSec
	b := g.p.Symbols[s.idx].bars[sec/60]
	w := s.weights[sl%binsPerMinute]
	tradesPerSec := float64(b.trades) * g.scale / 60 * w
	const frac = SliceNs / 1e9
	base := int64(sl) * SliceNs
	at := func() int64 { return base + g.rng.Int64N(SliceNs) }

	// Trades: taker orders arrive as a Poisson process; each fills against one or more makers,
	// published as one message per fill at the same exchange time.
	for range g.poisson(tradesPerSec * frac / s.tradesPerEvent) {
		t := at()
		fills := max(1, g.fills.sample(g.rng.Float64()))
		buy := g.rng.Float64() < 0.5
		for range fills {
			evs = append(evs, g.trade(s, t, buy))
		}
	}
	for range g.poisson(tradesPerSec * frac * g.p.Book.QuotesPerTrade) {
		evs = append(evs, g.quote(s, at()))
	}
	// L2: the exchange publishes a symbol's book changes at a fixed cadence (Binance batches
	// depth diffs), so messages are evenly spaced; a busier book puts more levels in each.
	if hz := g.p.Book.L2MsgsPerSec; hz > 0 {
		active := min(1, 0.5+tradesPerSec/10)
		levels := 1.0
		if c := g.p.Book.L2CalibTPS; c > 0 {
			levels = max(0.5, min(4, math.Sqrt(tradesPerSec/c)))
		}
		step := 1e9 / hz
		// the cadence's ticks that fall in this slice
		first := math.Ceil((float64(base)-s.l2Phase*step)/step)*step + s.l2Phase*step
		for t := first; t < float64(base)+SliceNs; t += step {
			if g.rng.Float64() < active {
				evs = append(evs, g.depth(s, int64(t), levels))
			}
		}
	}
	return evs
}

func (g *Generator) header(s *symState, ch Channel, buf []byte) []byte {
	buf = buf[:HeaderLen]
	clear(buf)
	binary.LittleEndian.PutUint32(buf[16:20], uint32(s.idx))
	buf[20] = byte(ch)
	return buf
}

func (g *Generator) exchMs(at int64) int64 { return g.p.StartMs + at/1e6 }

func (g *Generator) touch(s *symState, at int64) (bid, ask float64) {
	m := s.mid(float64(at%60e9) / 1e9)
	spread := float64(max(1, g.spread.sample(g.rng.Float64())))
	bid = math.Floor(m/s.tick-spread/2) * s.tick
	return bid, bid + spread*s.tick
}

func (g *Generator) qty(s *symState, price float64) float64 {
	n := math.Exp(g.p.Trade.NotionalLogMu + g.p.Trade.NotionalLogSD*g.rng.NormFloat64())
	q := n / price
	step := math.Pow10(-s.qtyDec)
	return math.Max(step, math.Round(q/step)*step)
}

func (g *Generator) trade(s *symState, at int64, buy bool) Event {
	bid, ask := g.touch(s, at)
	price := bid
	if buy {
		price = ask
	}
	s.tradeID++
	ms := g.exchMs(at)
	qty := g.qty(s, price)
	if g.compact {
		b := g.header(s, Trades, make([]byte, HeaderLen, HeaderLen+32))
		b = append(b, make([]byte, 32)...)
		binary.LittleEndian.PutUint64(b[HeaderLen:], math.Float64bits(price))
		binary.LittleEndian.PutUint64(b[HeaderLen+8:], math.Float64bits(qty))
		binary.LittleEndian.PutUint64(b[HeaderLen+16:], uint64(s.tradeID))
		flags := uint64(ms) << 1
		if buy {
			flags |= 1
		}
		binary.LittleEndian.PutUint64(b[HeaderLen+24:], flags)
		return Event{At: at, Sym: s.idx, Ch: Trades, Payload: b}
	}
	b := g.header(s, Trades, make([]byte, HeaderLen, HeaderLen+160))
	b = append(b, `{"e":"trade","E":`...)
	b = strconv.AppendInt(b, ms+1, 10)
	b = append(b, `,"T":`...)
	b = strconv.AppendInt(b, ms, 10)
	b = append(b, `,"s":"`...)
	b = append(b, s.name...)
	b = append(b, `","t":`...)
	b = strconv.AppendInt(b, s.tradeID, 10)
	b = append(b, `,"p":"`...)
	b = appendFixed(b, price, s.priceDec)
	b = append(b, `","q":"`...)
	b = appendFixed(b, qty, s.qtyDec)
	b = append(b, `","X":"MARKET","m":`...)
	b = strconv.AppendBool(b, !buy)
	b = append(b, '}')
	return Event{At: at, Sym: s.idx, Ch: Trades, Payload: b}
}

func (g *Generator) quote(s *symState, at int64) Event {
	bid, ask := g.touch(s, at)
	s.updateID++
	ms := g.exchMs(at)
	bidQty, askQty := g.qty(s, bid)*4, g.qty(s, ask)*4
	if g.compact {
		b := g.header(s, Quotes, make([]byte, HeaderLen, HeaderLen+32))
		b = append(b, make([]byte, 32)...)
		binary.LittleEndian.PutUint64(b[HeaderLen:], math.Float64bits(bid))
		binary.LittleEndian.PutUint64(b[HeaderLen+8:], math.Float64bits(bidQty))
		binary.LittleEndian.PutUint64(b[HeaderLen+16:], math.Float64bits(ask))
		binary.LittleEndian.PutUint64(b[HeaderLen+24:], math.Float64bits(askQty))
		return Event{At: at, Sym: s.idx, Ch: Quotes, Payload: b}
	}
	b := g.header(s, Quotes, make([]byte, HeaderLen, HeaderLen+180))
	b = append(b, `{"e":"bookTicker","u":`...)
	b = strconv.AppendInt(b, s.updateID, 10)
	b = append(b, `,"s":"`...)
	b = append(b, s.name...)
	b = append(b, `","b":"`...)
	b = appendFixed(b, bid, s.priceDec)
	b = append(b, `","B":"`...)
	b = appendFixed(b, bidQty, s.qtyDec)
	b = append(b, `","a":"`...)
	b = appendFixed(b, ask, s.priceDec)
	b = append(b, `","A":"`...)
	b = appendFixed(b, askQty, s.qtyDec)
	b = append(b, `","T":`...)
	b = strconv.AppendInt(b, ms, 10)
	b = append(b, `,"E":`...)
	b = strconv.AppendInt(b, ms+1, 10)
	b = append(b, '}')
	return Event{At: at, Sym: s.idx, Ch: Quotes, Payload: b}
}

func (g *Generator) depth(s *symState, at int64, levels float64) Event {
	bid, ask := g.touch(s, at)
	n := max(1, min(400, int(math.Round(float64(g.levels.sample(g.rng.Float64()))*levels))))
	first := s.updateID + 1
	s.updateID += int64(1 + g.rng.IntN(3))
	ms := g.exchMs(at)
	b := g.header(s, L2, make([]byte, HeaderLen, HeaderLen+120+n*28))
	b = append(b, `{"e":"depthUpdate","E":`...)
	b = strconv.AppendInt(b, ms+1, 10)
	b = append(b, `,"T":`...)
	b = strconv.AppendInt(b, ms, 10)
	b = append(b, `,"s":"`...)
	b = append(b, s.name...)
	b = append(b, `","U":`...)
	b = strconv.AppendInt(b, first, 10)
	b = append(b, `,"u":`...)
	b = strconv.AppendInt(b, s.updateID, 10)
	b = append(b, `,"pu":`...)
	b = strconv.AppendInt(b, first-1, 10)
	nb := 0
	for i := range n {
		if g.rng.Float64() < 0.5 || i == n-1 && nb == 0 {
			nb++
		}
	}
	level := func(b []byte, price float64) []byte {
		b = append(b, `["`...)
		b = appendFixed(b, price, s.priceDec)
		b = append(b, `","`...)
		q := 0.0
		if g.rng.Float64() >= g.p.Book.DeleteFrac {
			q = g.qty(s, price) * 3
		}
		b = appendFixed(b, q, s.qtyDec)
		return append(b, `"]`...)
	}
	b = append(b, `,"b":[`...)
	for i := range nb {
		if i > 0 {
			b = append(b, ',')
		}
		b = level(b, bid-float64(g.offset.sample(g.rng.Float64()))*s.tick)
	}
	b = append(b, `],"a":[`...)
	for i := range n - nb {
		if i > 0 {
			b = append(b, ',')
		}
		b = level(b, ask+float64(g.offset.sample(g.rng.Float64()))*s.tick)
	}
	b = append(b, "]}"...)
	return Event{At: at, Sym: s.idx, Ch: L2, Payload: b}
}

var pow10 = [...]float64{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12}

// appendFixed appends v with exactly dec decimals, as strconv.AppendFloat(b, v, 'f', dec, 64)
// does for the prices and quantities here, by formatting the scaled integer (several times
// faster: the generator shares a core with the clients).
func appendFixed(b []byte, v float64, dec int) []byte {
	if dec < 0 || dec >= len(pow10) {
		return strconv.AppendFloat(b, v, 'f', dec, 64)
	}
	if v < 0 {
		b = append(b, '-')
		v = -v
	}
	n := int64(math.Round(v * pow10[dec]))
	if dec == 0 {
		return strconv.AppendInt(b, n, 10)
	}
	var tmp [24]byte
	digits := strconv.AppendInt(tmp[:0], n, 10)
	for len(digits) <= dec {
		digits = append([]byte{'0'}, digits...)
	}
	cut := len(digits) - dec
	b = append(b, digits[:cut]...)
	b = append(b, '.')
	return append(b, digits[cut:]...)
}
