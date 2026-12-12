package drivers

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	leader0 "github.com/aperiodic-io/leader0/clients/go"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// leader0Driver publishes to Leader0 with its Go client.
//
// Topology: one stream per channel ("md.trades", ...). Leader0 has no partitions: a stream is
// made of writer logs, each ordered, and every producer shard is one writer of each stream,
// so a symbol's messages (always from the same shard) stay in order. A batch is acknowledged
// once 2 of the 3 nodes hold it (the cluster's config). Each (shard, stream) producer runs in
// its own goroutine: it batches using the common linger and byte target and keeps up to 8
// batches in flight (the client's pipelining), without payload compression.
//
// Subscribers: a live feed (Client.Follow) of the three streams per subscriber. With
// -opt read=poll, a cursor-based Consumer per stream polling from the beginning (with an idle
// backoff of 100 µs to 1 ms: Poll answers at once), one goroutine per stream; with also
// -opt poll=per-subscriber, one goroutine polling the streams in turn (the handler runs
// serially, as under push). With -opt read=push, Follow for the
// subscribers present from the start and, for the late one, a Tail per stream from the
// beginning; both wait on the node (pushed), with no poll loop. With -opt read=tail, a Tail per
// stream for every subscriber: it keeps its position, so one that ends (its node went) resumes
// from there on another node. A Follow has no position: when one of its nodes goes it ends,
// and the subscriber stops (logged).
type leader0Driver struct {
	cfg      driver.Config
	nodes    []string
	token    string
	batching driver.Batching
}

func init() { driver.Register("leader0", newLeader0) }

func newLeader0(c driver.Config) (driver.Driver, error) {
	var nodes []string
	for _, b := range c.Split() {
		nodes = append(nodes, "tcp://"+b)
	}
	b, err := c.Batching()
	if err != nil {
		return nil, err
	}
	if b.MaxBytes > 1<<20 {
		return nil, fmt.Errorf("leader0 batch_bytes cannot exceed 1048576")
	}
	if b.MaxRecords > driver.MaxBatchRecords {
		return nil, fmt.Errorf("leader0 batch_records cannot exceed %d", driver.MaxBatchRecords)
	}
	return &leader0Driver{cfg: c, nodes: nodes, token: c.Opt("token", "in-cluster"), batching: b}, nil
}

func (d *leader0Driver) Setup(ctx context.Context) error {
	deadline := time.Now().Add(3 * time.Minute)
	for {
		err := func() error {
			cl, err := leader0.Connect(d.nodes, d.token)
			if err != nil {
				return err
			}
			defer cl.Close()
			for _, t := range d.cfg.Topics {
				p := cl.Producer(t, "setup")
				p.Send(uint64(time.Now().UnixMicro()), nil, []byte("warmup"))
				cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				err := p.Sync(cctx)
				cancel()
				if err != nil {
					return err
				}
			}
			return nil
		}()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("leader0 not ready: %w", err)
		}
		time.Sleep(time.Second)
	}
}

func (d *leader0Driver) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	enableBatchStats(d.cfg)
	cl, err := leader0.Connect(d.nodes, d.token)
	if err != nil {
		return nil, err
	}
	p := &leader0Producer{cl: cl}
	for _, t := range d.cfg.Topics {
		w := &leader0Writer{p: cl.Producer(t, "shard-"+strconv.Itoa(id)), q: make(chan leader0Msg, 1<<16), batching: d.batching}
		w.p.SetCompression(d.cfg.Opt("compression", "false") == "true")
		p.writers = append(p.writers, w)
		p.wg.Add(1)
		go func() { defer p.wg.Done(); w.run() }()
	}
	return p, nil
}

type leader0Msg struct {
	v     []byte
	dedup []byte // the message's dedup id (duplicated feed handlers), or nil
	done  func(error)
}

type leader0Producer struct {
	cl      *leader0.Client
	writers []*leader0Writer
	wg      sync.WaitGroup
}

func (p *leader0Producer) Send(m driver.Message, done func(error)) {
	p.writers[m.Topic].q <- leader0Msg{m.Value, m.DedupID, done}
}

func (p *leader0Producer) Close() error {
	for _, w := range p.writers {
		close(w.q)
	}
	p.wg.Wait()
	return p.cl.Close()
}

// settled is the error to report for the batches the client counted as finished. The client
// reports ErrStillInFlight for the oldest batch when its outcome is still unknown at the append
// deadline: that batch is sent again and stays in flight (not counted), so the batches that did
// finish before it succeeded.
func settled(err error) error {
	if errors.Is(err, leader0.ErrStillInFlight) {
		return nil
	}
	return err
}

type leader0Writer struct {
	p        *leader0.Producer
	q        chan leader0Msg
	batching driver.Batching
	// done callbacks of the batches in flight, oldest first
	flying [][]func(error)
}

func (w *leader0Writer) run() {
	ctx := context.Background()
	r := batchReader[leader0Msg]{q: w.q, policy: w.batching, size: func(m leader0Msg) int {
		n := 14 + len(m.v)
		n += len(m.dedup) // the client sends an id of up to 1 KiB as itself
		return n
	}}
	finish := func() {
		err := w.p.Sync(ctx)
		for _, b := range w.flying {
			for _, d := range b {
				d(err)
			}
		}
	}
	// release reports the n oldest batches in flight to their senders
	release := func(n int, err error) {
		for ; n > 0 && len(w.flying) > 0; n-- {
			for _, d := range w.flying[0] {
				d(err)
			}
			w.flying = w.flying[1:]
		}
	}
	for {
		// take the acks that have arrived (the client's Reap: without it, a batch's ack is seen
		// only when Flush needs its slot, or on Sync)
		if n, err := w.p.Reap(); n > 0 {
			release(n, settled(err))
		}
		// nothing queued: wait for the next message or the oldest batch's ack, whichever first
		var m leader0Msg
		var ok bool
		if r.pending != nil {
			m, ok = *r.pending, true
			r.pending = nil
		} else if oldest := w.p.Oldest(); oldest != nil {
			select {
			case m, ok = <-w.q:
			case err := <-oldest:
				if err := w.p.Reaped(err); !errors.Is(err, leader0.ErrStillInFlight) {
					release(1, err)
				}
				continue
			}
		} else {
			m, ok = <-w.q
		}
		if !ok {
			finish()
			return
		}
		r.pending = &m
		msgs := r.next()
		batch := make([]func(error), 0, len(msgs))
		now := uint64(time.Now().UnixMicro())
		for _, m := range msgs {
			w.p.Send(now, m.dedup, m.v)
			batch = append(batch, m.done)
		}
		before := w.p.InFlight()
		err := w.p.Flush(ctx)
		w.flying = append(w.flying, batch)
		// batches the client reaped to make room were acknowledged (or failed: err)
		err = settled(err)
		for reaped := before + 1 - w.p.InFlight(); reaped > 0 && len(w.flying) > 0; reaped-- {
			for _, d := range w.flying[0] {
				d(err)
			}
			w.flying = w.flying[1:]
		}
	}
}

func (d *leader0Driver) Consume(ctx context.Context, id int, h driver.Handler) error {
	cl, err := leader0.Connect(d.nodes, d.token)
	if err != nil {
		return err
	}
	if d.cfg.Opt("read", "follow") == "poll" && d.cfg.Opt("poll", "per-stream") == "per-subscriber" {
		// one goroutine polls the subscriber's streams in turn: the handler runs serially, as
		// it does under push (one Follow per subscriber), so a slow handler reads at the same rate
		cs := make([]*leader0.Consumer, 0, len(d.cfg.Topics))
		for _, t := range d.cfg.Topics {
			c, err := cl.Consumer(ctx, t, "", leader0.Beginning())
			if err != nil {
				return err
			}
			cs = append(cs, c)
		}
		go func() {
			idle := 0
			for ctx.Err() == nil {
				got := false
				for _, c := range cs {
					evs, err := c.Poll(ctx, 4<<20)
					if err != nil || len(evs) == 0 {
						continue
					}
					got = true
					for _, e := range evs {
						h(e.Payload)
					}
				}
				if got {
					idle = 0
					continue
				}
				idle++
				time.Sleep(time.Duration(min(idle, 10)) * 100 * time.Microsecond)
			}
		}()
		go func() { <-ctx.Done(); cl.Close() }()
		return nil
	}
	if d.cfg.Opt("read", "follow") == "poll" {
		for _, t := range d.cfg.Topics {
			c, err := cl.Consumer(ctx, t, "", leader0.Beginning())
			if err != nil {
				return err
			}
			go func() {
				idle := 0
				for ctx.Err() == nil {
					evs, err := c.Poll(ctx, 4<<20)
					if err != nil || len(evs) == 0 {
						idle++
						time.Sleep(time.Duration(min(idle, 10)) * 100 * time.Microsecond)
						continue
					}
					idle = 0
					for _, e := range evs {
						h(e.Payload)
					}
				}
			}()
		}
		go func() { <-ctx.Done(); cl.Close() }()
		return nil
	}
	if read := d.cfg.Opt("read", "follow"); read == "tail" || (read == "push" && id+1 == d.cfg.LateConsumer) {
		for _, t := range d.cfg.Topics {
			tl, err := cl.Tail(ctx, t, leader0.Cursor{})
			if err != nil {
				return err
			}
			go func() {
				for ctx.Err() == nil {
					evs, err := tl.Next(ctx)
					if err != nil {
						if ctx.Err() != nil {
							break
						}
						// the tail ended (its node or connection): resume from its position
						at := tl.Cursor()
						_ = tl.Close()
						for ctx.Err() == nil {
							if tl, err = cl.Tail(ctx, t, at); err == nil {
								break
							}
							time.Sleep(100 * time.Millisecond)
						}
						continue
					}
					for _, e := range evs {
						h(e.Payload)
					}
				}
				if tl != nil {
					_ = tl.Close()
				}
			}()
		}
		go func() { <-ctx.Done(); cl.Close() }()
		return nil
	}
	f, err := cl.Follow(ctx, d.cfg.Topics)
	if err != nil {
		return err
	}
	// wait for the feed to confirm every stream before the run starts
	members := 0
	for members < len(d.cfg.Topics) {
		_, ch, err := f.Next(ctx)
		if err != nil {
			return err
		}
		if ch != nil {
			members += len(ch.Added)
		}
	}
	go func() {
		defer cl.Close()
		defer f.Close()
		for ctx.Err() == nil {
			evs, _, err := f.Next(ctx)
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("leader0: subscriber %d: follow ended: %v", id, err)
				}
				return
			}
			for _, e := range evs {
				h(e.Payload)
			}
		}
	}()
	return nil
}

func (d *leader0Driver) Close() error { return nil }
