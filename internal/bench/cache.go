package bench

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

// The generator costs CPU on the client's core while it runs (formatting ~35k JSON messages a
// second). So a run's messages are generated once, before the clock starts, into a file that
// every run of the same scenario replays: reading it back is a fraction of the cost, and every
// system gets byte-identical input.
//
// File: "MDB1", then per event: At (i64), Sym (i32), Ch (u8), len (u32), payload.

const cacheMagic = "MDB2"

func cachePath(dir string, p *gen.Profile, scale float64, seed uint64, payload string) string {
	return filepath.Join(dir, fmt.Sprintf("v2-%s-%s-s%g-w%d-m%d-t%d-seed%d.mdb", payload, p.Name, scale, p.WarmupMinutes, p.Minutes, p.StartMs, seed))
}

// ensureCache writes the scenario's messages to the cache file unless it is there.
func ensureCache(path string, p *gen.Profile, scale float64, seed uint64, compact bool) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	t0 := time.Now()
	f, err := os.Create(path + ".part")
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 4<<20)
	w.WriteString(cacheMagic)
	g := gen.New(p, 0, 1, scale, seed)
	g.SetCompact(compact)
	var hdr [17]byte
	n := 0
	for {
		evs, ok := g.Next()
		if !ok {
			break
		}
		for _, e := range evs {
			binary.LittleEndian.PutUint64(hdr[0:8], uint64(e.At))
			binary.LittleEndian.PutUint32(hdr[8:12], uint32(e.Sym))
			hdr[12] = byte(e.Ch)
			binary.LittleEndian.PutUint32(hdr[13:17], uint32(len(e.Payload)))
			w.Write(hdr[:])
			w.Write(e.Payload)
			n++
		}
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	log.Printf("generated %d messages into %s in %.0fs", n, path, time.Since(t0).Seconds())
	return os.Rename(path+".part", path)
}

// replayCache feeds the cached events in slices of gen.SliceNs, like the generator does. With
// loop it starts again at the end (until ctx is done), adding the first pass's highest sequence
// number of each (symbol, channel) on every pass, so every message stays unique.
func replayCache(ctx context.Context, path string, feed chan<- []gen.Event, loop bool) error {
	defer close(feed)
	maxSeq := map[uint64]uint64{}
	for pass := uint64(0); ; pass++ {
		if err := replayPass(ctx, path, feed, pass, maxSeq); err != nil || !loop || ctx.Err() != nil {
			return err
		}
	}
}

func replayPass(ctx context.Context, path string, feed chan<- []gen.Event, pass uint64, maxSeq map[uint64]uint64) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 4<<20)
	magic := make([]byte, 4)
	if _, err := io.ReadFull(r, magic); err != nil || string(magic) != cacheMagic {
		return fmt.Errorf("%s: not a message cache", path)
	}
	var hdr [17]byte
	var cur []gen.Event
	slice := int64(-1)
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		at := int64(binary.LittleEndian.Uint64(hdr[0:8]))
		payload := make([]byte, binary.LittleEndian.Uint32(hdr[13:17]))
		if _, err := io.ReadFull(r, payload); err != nil {
			return err
		}
		if len(payload) >= gen.HeaderLen {
			k := uint64(binary.LittleEndian.Uint32(payload[16:20]))<<8 | uint64(payload[20])
			seq := binary.LittleEndian.Uint64(payload[8:16])
			if pass == 0 {
				maxSeq[k] = max(maxSeq[k], seq)
			} else {
				binary.LittleEndian.PutUint64(payload[8:16], seq+pass*maxSeq[k])
			}
			allKey := uint64(binary.LittleEndian.Uint32(payload[16:20]))<<8 | 255
			allSeq := binary.LittleEndian.Uint64(payload[24:32])
			if pass == 0 {
				maxSeq[allKey] = max(maxSeq[allKey], allSeq)
			} else {
				binary.LittleEndian.PutUint64(payload[24:32], allSeq+pass*maxSeq[allKey])
			}
		}
		if s := at / gen.SliceNs; s != slice {
			if len(cur) > 0 {
				select {
				case feed <- cur:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			cur, slice = make([]gen.Event, 0, cap(cur)), s
		}
		cur = append(cur, gen.Event{At: at, Sym: int32(binary.LittleEndian.Uint32(hdr[8:12])), Ch: gen.Channel(hdr[12]), Payload: payload})
	}
	if len(cur) > 0 {
		select {
		case feed <- cur:
		case <-ctx.Done():
		}
	}
	return nil
}
