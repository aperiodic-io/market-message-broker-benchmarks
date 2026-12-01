// Package gen synthesises a realistic multi-symbol market-data feed (quotes, L2 updates and
// trades) from a profile calibrated on public exchange data (calibrate/calibrate.py).
package gen

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
)

// Profile is the calibrated description of a market window (profiles/*.json).
type Profile struct {
	Name          string     `json:"name"`
	Description   string     `json:"description"`
	StartMs       int64      `json:"start_ms"`
	WarmupMinutes int        `json:"warmup_minutes"`
	Minutes       int        `json:"minutes"`
	Trade         TradeModel `json:"trade_model"`
	Book          BookModel  `json:"book_model"`
	Symbols       []Symbol   `json:"symbols"`
}

// TradeModel says how trades cluster and how large they are.
type TradeModel struct {
	FillsPerEventMean float64            `json:"fills_per_event_mean"`
	FillsHist         map[string]float64 `json:"fills_hist"`
	Burst             Burst              `json:"burst"`
	NotionalLogMu     float64            `json:"notional_log_mu"`
	NotionalLogSD     float64            `json:"notional_log_sd"`
}

// Burst is the intensity of taker events per 100 ms bin within a minute: lognormal with log-sd
// LogSD, and correlated across symbols by MarketCorr (a market-wide factor every symbol shares).
type Burst struct {
	BinMs      int     `json:"bin_ms"`
	LogSD      float64 `json:"log_sd"`
	MarketCorr float64 `json:"market_corr"`
}

// BookModel says how often the top of book and the depth change, and where.
type BookModel struct {
	QuotesPerTrade  float64            `json:"quotes_per_trade"`
	L2MsgsPerSec    float64            `json:"l2_msgs_per_sec"`
	L2CalibTPS      float64            `json:"l2_calib_trades_per_sec"`
	LevelsHist      map[string]float64 `json:"levels_hist"`
	OffsetHist      map[string]float64 `json:"offset_hist"`
	DeleteFrac      float64            `json:"delete_frac"`
	SpreadTicksHist map[string]float64 `json:"spread_ticks_hist"`
}

// Symbol is one instrument: its price precision and its per-minute bars.
type Symbol struct {
	Symbol        string  `json:"symbol"`
	PriceDecimals int     `json:"price_decimals"`
	Bars          [][]any `json:"bars"` // [open, high, low, close (strings), trades (number)]
	bars          []bar
}

type bar struct {
	o, h, l, c float64
	trades     int
}

// Load reads a profile.
func Load(path string) (*Profile, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var p Profile
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if err := p.Rebuild(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return &p, nil
}

// Rebuild parses the bars again (after Symbols or their Bars were replaced).
func (p *Profile) Rebuild() error {
	if len(p.Symbols) == 0 {
		return fmt.Errorf("no symbols")
	}
	syms := make([]Symbol, len(p.Symbols))
	for i, s := range p.Symbols {
		s.bars = nil
		for _, b := range s.Bars {
			f := func(i int) float64 { v, _ := strconv.ParseFloat(b[i].(string), 64); return v }
			s.bars = append(s.bars, bar{f(0), f(1), f(2), f(3), int(b[4].(float64))})
		}
		if len(s.bars) < p.TotalMinutes() {
			return fmt.Errorf("%s has %d bars, need %d", s.Symbol, len(s.bars), p.TotalMinutes())
		}
		syms[i] = s
	}
	p.Symbols = syms
	return nil
}

// TotalMinutes is warm-up plus measured minutes.
func (p *Profile) TotalMinutes() int { return p.WarmupMinutes + p.Minutes }

// hist is a discrete distribution sampled by inverse CDF.
type hist struct {
	vals []int
	cdf  []float64
}

func newHist(m map[string]float64, def int) hist {
	h := hist{}
	type kv struct {
		k int
		v float64
	}
	var kvs []kv
	for k, v := range m {
		n, err := strconv.Atoi(k)
		if err == nil && v > 0 {
			kvs = append(kvs, kv{n, v})
		}
	}
	sort.Slice(kvs, func(i, j int) bool { return kvs[i].k < kvs[j].k })
	tot := 0.0
	for _, e := range kvs {
		tot += e.v
	}
	acc := 0.0
	for _, e := range kvs {
		acc += e.v / tot
		h.vals = append(h.vals, e.k)
		h.cdf = append(h.cdf, acc)
	}
	if len(h.vals) == 0 {
		h.vals, h.cdf = []int{def}, []float64{1}
	}
	return h
}

func (h hist) sample(u float64) int {
	i := sort.SearchFloat64s(h.cdf, u)
	if i >= len(h.vals) {
		i = len(h.vals) - 1
	}
	return h.vals[i]
}

func (h hist) mean() float64 {
	m, prev := 0.0, 0.0
	for i, v := range h.vals {
		m += float64(v) * (h.cdf[i] - prev)
		prev = h.cdf[i]
	}
	return m
}
