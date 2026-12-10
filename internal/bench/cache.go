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
	var maxSeq seqMax
	for pass := uint64(0); ; pass++ {
		if err := replayPass(ctx, path, feed, pass, &maxSeq); err != nil || !loop || ctx.Err() != nil {
			return err
		}
	}
}

// seqMax is the highest sequence number of each (symbol, channel), and of each symbol across
// channels (channel 255), in the first pass: index sym*256 + channel.
type seqMax []uint64

func (m *seqMax) at(sym uint32, ch byte) *uint64 {
	i := int(sym)<<8 | int(ch)
	if i >= len(*m) {
		grown := make([]uint64, max(i+1, 2*len(*m), 64<<8))
		copy(grown, *m)
		*m = grown
	}
	return &(*m)[i]
}

// chunkSize is how much of the cache file replayPass reads at once, straight into a fresh
// buffer that the payloads are then sliced from: one copy from the page cache, one allocation
// per ~10,000 messages, and each payload capped so a driver appending to one cannot write into
// the next.
const chunkSize = 4 << 20

// dropEvery is how often replayPass tells the kernel it is done with the bytes read so far:
// a cache file is read once per pass, and its pages would otherwise fill the client container's
// page cache up to its memory limit, where the kernel reclaims them in the harness's threads.
const dropEvery = 64 << 20

const recordHeader = 17 // At (i64), Sym (i32), Ch (u8), len (u32)

func replayPass(ctx context.Context, path string, feed chan<- []gen.Event, pass uint64, maxSeq *seqMax) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	adviseSequential(f)
	magic := make([]byte, 4)
	if _, err := io.ReadFull(f, magic); err != nil || string(magic) != cacheMagic {
		return fmt.Errorf("%s: not a message cache", path)
	}
	var cur []gen.Event
	slice := int64(-1)
	var buf []byte // read but not yet parsed (the tail of the current chunk)
	read, dropped := int64(4), int64(0)
	eof := false
	// fill makes at least n bytes available in buf, moving a partial record into a new chunk
	fill := func(n int) error {
		if len(buf) >= n {
			return nil
		}
		chunk := make([]byte, max(chunkSize, n))
		k := copy(chunk, buf)
		for k < n {
			m, err := f.Read(chunk[k:])
			k += m
			read += int64(m)
			if err == io.EOF {
				eof = true
				break
			}
			if err != nil {
				return err
			}
			if k >= n && m > 0 {
				break
			}
		}
		buf = chunk[:k]
		if read-dropped >= dropEvery {
			dropCached(f, read&^4095)
			dropped = read
		}
		if k < n {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	for {
		if err := fill(recordHeader); err != nil {
			if eof && len(buf) == 0 {
				break
			}
			return err
		}
		hdr := buf[:recordHeader]
		at := int64(binary.LittleEndian.Uint64(hdr[0:8]))
		sym32 := int32(binary.LittleEndian.Uint32(hdr[8:12]))
		ch8 := gen.Channel(hdr[12])
		n := int(binary.LittleEndian.Uint32(hdr[13:17]))
		if err := fill(recordHeader + n); err != nil {
			return err
		}
		payload := buf[recordHeader : recordHeader+n : recordHeader+n]
		buf = buf[recordHeader+n:]
		if len(payload) >= gen.HeaderLen {
			sym, ch := binary.LittleEndian.Uint32(payload[16:20]), payload[20]
			seq := binary.LittleEndian.Uint64(payload[8:16])
			if m := maxSeq.at(sym, ch); pass == 0 {
				*m = max(*m, seq)
			} else {
				binary.LittleEndian.PutUint64(payload[8:16], seq+pass**m)
			}
			allSeq := binary.LittleEndian.Uint64(payload[24:32])
			if m := maxSeq.at(sym, 255); pass == 0 {
				*m = max(*m, allSeq)
			} else {
				binary.LittleEndian.PutUint64(payload[24:32], allSeq+pass**m)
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
		cur = append(cur, gen.Event{At: at, Sym: sym32, Ch: ch8, Payload: payload})
	}
	if len(cur) > 0 {
		select {
		case feed <- cur:
		case <-ctx.Done():
		}
	}
	dropCached(f, 0)
	return nil
}
