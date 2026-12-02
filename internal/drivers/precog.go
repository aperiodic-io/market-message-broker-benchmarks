package drivers

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	precog "github.com/aperiodic-io/precog-client/go"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// precogDriver publishes to Precog with its Go client.
//
// Topology: one stream per channel ("md.trades", ...). Precog has no partitions: a stream is
// made of writer logs, each ordered, and every producer shard is one writer of each stream,
// so a symbol's messages (always from the same shard) stay in order. A batch is acknowledged
// once 2 of the 3 nodes hold it (the cluster's config). Each (shard, stream) producer runs in
// its own goroutine: it takes everything queued, sends it as one batch and keeps up to 8
// batches in flight (the client's pipelining), without payload compression.
//
// Subscribers: a live feed (Client.Follow) of the three streams per subscriber, or with
// -opt read=poll a cursor-based Consumer per stream polling from the beginning.
type precogDriver struct {
	cfg    driver.Config
	nodes  []string
	token  string
	linger time.Duration
}

func init() { driver.Register("precog", newPrecog) }

func newPrecog(c driver.Config) (driver.Driver, error) {
	var nodes []string
	for _, b := range c.Split() {
		nodes = append(nodes, "tcp://"+b)
	}
	linger, err := time.ParseDuration(c.Opt("linger", "1ms"))
	if err != nil {
		return nil, err
	}
	return &precogDriver{cfg: c, nodes: nodes, token: c.Opt("token", "in-cluster"), linger: linger}, nil
}

func (d *precogDriver) Setup(ctx context.Context) error {
	deadline := time.Now().Add(3 * time.Minute)
	for {
		err := func() error {
			cl, err := precog.Connect(d.nodes, d.token)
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
			return fmt.Errorf("precog not ready: %w", err)
		}
		time.Sleep(time.Second)
	}
}

func (d *precogDriver) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	cl, err := precog.Connect(d.nodes, d.token)
	if err != nil {
		return nil, err
	}
	p := &precogProducer{cl: cl}
	for _, t := range d.cfg.Topics {
		w := &precogWriter{p: cl.Producer(t, "shard-"+strconv.Itoa(id)), q: make(chan precogMsg, 1<<16), linger: d.linger,
			syncIdle: d.cfg.Opt("sync_idle", "false") == "true"}
		w.p.SetCompression(d.cfg.Opt("compression", "false") == "true")
		p.writers = append(p.writers, w)
		p.wg.Add(1)
		go func() { defer p.wg.Done(); w.run() }()
	}
	return p, nil
}

type precogMsg struct {
	v     []byte
	dedup []byte // the message's dedup id (duplicated feed handlers), or nil
	done  func(error)
}

type precogProducer struct {
	cl      *precog.Client
	writers []*precogWriter
	wg      sync.WaitGroup
}

// The client reports a batch's ack only when it next needs the slot (8 in flight) or on Sync,
// so the time a done callback runs is not the time of the ack: the runner leaves Precog's ack
// latency out (end-to-end latency is unaffected).
func (p *precogProducer) AckTimesUnreliable() {}

func (p *precogProducer) Send(m driver.Message, done func(error)) {
	p.writers[m.Topic].q <- precogMsg{m.Value, m.DedupID, done}
}

func (p *precogProducer) Flush() {}

func (p *precogProducer) Close() error {
	for _, w := range p.writers {
		close(w.q)
	}
	p.wg.Wait()
	return p.cl.Close()
}

type precogWriter struct {
	p        *precog.Producer
	q        chan precogMsg
	linger   time.Duration
	syncIdle bool
	// done callbacks of the batches in flight, oldest first
	flying [][]func(error)
}

func (w *precogWriter) run() {
	ctx := context.Background()
	finish := func() {
		err := w.p.Sync(ctx)
		for _, b := range w.flying {
			for _, d := range b {
				d(err)
			}
		}
	}
	for {
		// in saturation runs the benchmark waits for acks before sending more, so when nothing
		// is queued, collect the acks of the batches in flight (the client reports them only
		// when it needs the slot, or on Sync)
		if w.syncIdle && len(w.q) == 0 && len(w.flying) > 0 {
			err := w.p.Sync(ctx)
			for _, b := range w.flying {
				for _, d := range b {
					d(err)
				}
			}
			w.flying = nil
		}
		m, ok := <-w.q
		if !ok {
			finish()
			return
		}
		batch := []func(error){m.done}
		now := uint64(time.Now().UnixMicro())
		w.p.Send(now, m.dedup, m.v)
		// collect for up to linger (like Kafka's linger.ms), or until the batch is full
		var timer *time.Timer
		var deadline <-chan time.Time
		if w.linger > 0 {
			timer = time.NewTimer(w.linger)
			deadline = timer.C
		}
	drain:
		for ok && !w.p.IsFull() {
			if deadline == nil {
				select {
				case m, ok = <-w.q:
				default:
					break drain
				}
			} else {
				select {
				case m, ok = <-w.q:
				case <-deadline:
					break drain
				}
			}
			if ok {
				w.p.Send(now, m.dedup, m.v)
				batch = append(batch, m.done)
			}
		}
		if timer != nil {
			timer.Stop()
		}
		before := w.p.InFlight()
		err := w.p.Flush(ctx)
		w.flying = append(w.flying, batch)
		// batches the client reaped to make room were acknowledged (or failed: err)
		for reaped := before + 1 - w.p.InFlight(); reaped > 0 && len(w.flying) > 0; reaped-- {
			for _, d := range w.flying[0] {
				d(err)
			}
			w.flying = w.flying[1:]
		}
		if !ok {
			finish()
			return
		}
	}
}

func (d *precogDriver) Consume(ctx context.Context, id int, h driver.Handler) error {
	cl, err := precog.Connect(d.nodes, d.token)
	if err != nil {
		return err
	}
	if d.cfg.Opt("read", "follow") == "poll" {
		var mu sync.Mutex
		for _, t := range d.cfg.Topics {
			c, err := cl.Consumer(ctx, t, "", precog.Beginning())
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
					mu.Lock()
					for _, e := range evs {
						h(e.Payload)
					}
					mu.Unlock()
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
				return
			}
			for _, e := range evs {
				h(e.Payload)
			}
		}
	}()
	return nil
}

func (d *precogDriver) Close() error { return nil }
