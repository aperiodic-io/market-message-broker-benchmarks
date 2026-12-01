// mdgen runs the market-data generator on its own (no broker) and describes what it produces:
// messages and bytes per channel, rates per minute against the source data, burstiness, and
// sample messages. It checks the generator against the profile it was calibrated on.
//
//	mdgen -profile profiles/binance-usdm-2025-10-10.json [-scale 1] [-samples 2] [-out messages.jsonl]
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"sort"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

func main() {
	profile := flag.String("profile", "profiles/binance-usdm-2025-10-10.json", "market profile")
	scale := flag.Float64("scale", 1, "multiply every message rate")
	samples := flag.Int("samples", 2, "sample messages to print per channel")
	out := flag.String("out", "", "also write every message body (JSON lines, without the header) here")
	seed := flag.Uint64("seed", 1, "random seed")
	flag.Parse()
	p, err := gen.Load(*profile)
	if err != nil {
		log.Fatal(err)
	}
	g := gen.New(p, 0, 1, *scale, *seed)
	var w *bufio.Writer
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		w = bufio.NewWriterSize(f, 1<<20)
		defer w.Flush()
	}

	type chStats struct {
		n, bytes int64
		sizes    []int
	}
	var chans [gen.NumChannels]chStats
	minutes := p.TotalMinutes()
	perMinute := make([][gen.NumChannels]int64, minutes)
	perSlice := []int64{}
	symTrades := make([][]int64, len(p.Symbols))
	for i := range symTrades {
		symTrades[i] = make([]int64, minutes)
	}
	printed := [gen.NumChannels]int{}
	for {
		evs, ok := g.Next()
		if !ok {
			break
		}
		perSlice = append(perSlice, int64(len(evs)))
		for _, e := range evs {
			c := &chans[e.Ch]
			body := e.Payload[gen.HeaderLen:]
			c.n++
			c.bytes += int64(len(e.Payload))
			if c.n%97 == 0 {
				c.sizes = append(c.sizes, len(body))
			}
			m := int(e.At / 60e9)
			perMinute[m][e.Ch]++
			if e.Ch == gen.Trades {
				symTrades[e.Sym][m]++
			}
			if printed[e.Ch] < *samples {
				printed[e.Ch]++
				fmt.Printf("sample %-6s %s\n", e.Ch, body)
			}
			if w != nil {
				w.Write(body)
				w.WriteByte('\n')
			}
		}
	}
	secs := float64(minutes * 60)
	var tot, totB int64
	fmt.Printf("\n%-7s %12s %10s %10s %8s %8s %8s\n", "channel", "messages", "msg/s", "MB/s", "p50 B", "p99 B", "max B")
	for i, c := range chans {
		sort.Ints(c.sizes)
		q := func(f float64) int {
			if len(c.sizes) == 0 {
				return 0
			}
			return c.sizes[min(len(c.sizes)-1, int(f*float64(len(c.sizes))))]
		}
		fmt.Printf("%-7s %12d %10.0f %10.2f %8d %8d %8d\n", gen.Channel(i), c.n, float64(c.n)/secs, float64(c.bytes)/secs/1e6, q(.5), q(.99), q(1))
		tot += c.n
		totB += c.bytes
	}
	fmt.Printf("%-7s %12d %10.0f %10.2f\n\n", "all", tot, float64(tot)/secs, float64(totB)/secs/1e6)

	fmt.Printf("%-6s %10s %10s %10s %10s %14s\n", "minute", "trades/s", "quotes/s", "l2/s", "all/s", "source trades/s")
	for m := range minutes {
		var src int64
		for _, s := range p.Symbols {
			src += int64(s.Bars[m][4].(float64))
		}
		r := perMinute[m]
		mark := ""
		if m < p.WarmupMinutes {
			mark = " (warm-up)"
		}
		fmt.Printf("%-6d %10.0f %10.0f %10.0f %10.0f %14.0f%s\n", m, float64(r[0])/60, float64(r[1])/60, float64(r[2])/60,
			float64(r[0]+r[1]+r[2])/60, float64(src)*(*scale)/60, mark)
	}

	// Burstiness: the busiest 100 ms against the mean, per minute.
	fmt.Printf("\nbusiest 100 ms of each minute, as a rate, against the minute's mean rate:\n")
	for m := range minutes {
		var sum, peak int64
		for _, n := range perSlice[m*600 : (m+1)*600] {
			sum += n
			peak = max(peak, n)
		}
		fmt.Printf("  minute %2d: mean %7.0f/s, busiest 100 ms %7.0f/s (x%.1f)\n", m, float64(sum)/60, float64(peak)*10, float64(peak)*600/math.Max(1, float64(sum)))
	}

	// Trades per symbol against the source bars (the generator's Poisson draws should match).
	var errSum, n float64
	for i, s := range p.Symbols {
		for m := range minutes {
			src := s.Bars[m][4].(float64) * *scale
			if src > 1000 {
				errSum += math.Abs(float64(symTrades[i][m])-src) / src
				n++
			}
		}
	}
	fmt.Printf("\nmean |generated - source| / source of trades per symbol-minute (>1000 trades): %.2f%%\n", 100*errSum/math.Max(1, n))
}
