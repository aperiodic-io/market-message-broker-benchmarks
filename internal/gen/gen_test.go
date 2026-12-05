package gen

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

// appendFixed must print what strconv does for every price and quantity the generator makes.
func TestAppendFixed(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 200000; i++ {
		dec := r.IntN(9)
		// values on the grid of dec decimals, as prices and quantities are
		v := float64(r.Int64N(1e11)) / pow10[dec]
		want := strconv.AppendFloat(nil, v, 'f', dec, 64)
		if got := appendFixed(nil, v, dec); string(got) != string(want) {
			t.Fatalf("appendFixed(%v, %d) = %s, want %s", v, dec, got, want)
		}
	}
	for _, c := range []struct {
		v   float64
		dec int
		s   string
	}{{0, 2, "0.00"}, {0.004723, 6, "0.004723"}, {110847.2, 1, "110847.2"}, {135388, 0, "135388"}, {1e-05, 5, "0.00001"}} {
		if got := string(appendFixed(nil, c.v, c.dec)); got != c.s {
			t.Errorf("appendFixed(%v, %d) = %s, want %s", c.v, c.dec, got, c.s)
		}
	}
}

// The generator is deterministic for a seed, numbers every (symbol, channel) from 1 without
// gaps in publish order, and keeps events in time order.
func TestGeneratorSequences(t *testing.T) {
	p, err := Load("../../profiles/binance-usdm-2025-10-10.json")
	if err != nil {
		t.Skip(err)
	}
	p.Minutes, p.WarmupMinutes = 1, 0
	g := New(p, 0, 1, 1, 7)
	next := map[[2]int]uint64{}
	allNext := map[int32]uint64{}
	last := int64(-1)
	n := 0
	for {
		evs, ok := g.Next()
		if !ok {
			break
		}
		for _, e := range evs {
			if e.At < last {
				t.Fatalf("event at %d after %d", e.At, last)
			}
			last = e.At
			_, seq, sym, ch, ok := ParseHeader(e.Payload)
			if !ok || sym != e.Sym || ch != e.Ch {
				t.Fatalf("bad header")
			}
			k := [2]int{int(sym), int(ch)}
			next[k]++
			if seq != next[k] {
				t.Fatalf("symbol %d channel %d: sequence %d, want %d", sym, ch, seq, next[k])
			}
			allNext[sym]++
			if all := binary.LittleEndian.Uint64(e.Payload[24:32]); all != allNext[sym] {
				t.Fatalf("symbol %d global sequence %d, want %d", sym, all, allNext[sym])
			}
			n++
		}
	}
	if n < 100000 {
		t.Fatalf("only %d events in a minute", n)
	}
}

func TestCompactTradeAndQuoteValues(t *testing.T) {
	p, err := Load("../../profiles/binance-usdm-2025-10-10.json")
	if err != nil {
		t.Fatal(err)
	}
	a, b := New(p, 0, 1, 1, 7), New(p, 0, 1, 1, 7)
	b.SetCompact(true)
	checked := map[Channel]bool{}
	for i := 0; i < 10 && len(checked) < 2; i++ {
		jsonEvents, _ := a.Next()
		binaryEvents, _ := b.Next()
		if len(jsonEvents) != len(binaryEvents) {
			t.Fatal("compact generation changed event count")
		}
		for j, event := range jsonEvents {
			compact := binaryEvents[j]
			if event.At != compact.At || event.Sym != compact.Sym || event.Ch != compact.Ch {
				t.Fatal("compact generation changed event order")
			}
			if event.Ch == L2 || checked[event.Ch] {
				continue
			}
			if len(compact.Payload) != 64 {
				t.Fatalf("compact size: %d", len(compact.Payload))
			}
			var obj map[string]any
			if err := json.Unmarshal(event.Payload[HeaderLen:], &obj); err != nil {
				t.Fatal(err)
			}
			keys := []string{"p", "q"}
			if event.Ch == Quotes {
				keys = []string{"b", "B", "a", "A"}
			}
			for k, field := range keys {
				want, err := strconv.ParseFloat(obj[field].(string), 64)
				if err != nil {
					t.Fatal(err)
				}
				got := math.Float64frombits(binary.LittleEndian.Uint64(compact.Payload[HeaderLen+k*8:]))
				if math.Abs(got-want) > 1e-6*math.Max(1, math.Abs(want)) {
					t.Fatalf("%s: %v vs %v", field, got, want)
				}
			}
			checked[event.Ch] = true
		}
	}
	if len(checked) != 2 {
		t.Fatalf("checked channels %v", checked)
	}
}
