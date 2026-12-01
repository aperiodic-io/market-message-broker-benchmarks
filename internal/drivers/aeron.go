//go:build wip

package drivers

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lirm/aeron-go/aeron"
	aatomic "github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	"github.com/lirm/aeron-go/archive"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// aeronDriver publishes through Aeron and records with Aeron Archive (1.44.1, the latest the Go
// client lirm/aeron-go speaks: it checks the media driver's CnC version exactly).
//
// Aeron is a messaging library, not a broker: a client talks to a media driver on its own host
// over shared memory, and Aeron Archive records streams to disk. Topology:
//
//   - aeron-0: an archiving media driver that records every publication (one stream per
//     channel; every publisher is its own session, so each (publisher, channel) is one
//     recording, in order).
//   - aeron-1, aeron-2: archives that replicate aeron-0's recordings live. Aeron Archive
//     replicates asynchronously (there is no 2-of-3 acknowledgement; that is Aeron Cluster's,
//     a replicated state machine), so a publish counts as acknowledged once aeron-0 has
//     recorded it (its recording position passed the message), one copy.
//   - The benchmark client's own media driver runs beside it (systems/aeron), on its core.
//
// Publishers: one exclusive publication per (publisher, channel) over UDP to aeron-0; an offer
// that is back-pressured is retried (the pacer waits: back-pressure shows in the latencies).
// Subscribers: each replays every recording from the start and follows it live (Aeron
// Archive's durable read path), over UDP to the client's driver.
type aeronDriver struct {
	cfg       driver.Config
	dir       string
	pubChan   string
	ctlChan   []string // control channels of aeron-0, aeron-1, aeron-2
	self      string   // the client's host, for response and replay channels
	producers atomic.Int32
	replicate sync.Once
}

func init() { driver.Register("aeron", newAeron) }

func newAeron(c driver.Config) (driver.Driver, error) {
	var ctl []string
	for _, b := range c.Split() {
		ctl = append(ctl, "aeron:udp?endpoint="+b)
	}
	host := strings.Split(c.Split()[0], ":")[0]
	return &aeronDriver{
		cfg: c, dir: c.Opt("dir", "/dev/shm/aeron"), ctlChan: ctl, self: c.Opt("self", "aeron-client"),
		pubChan: "aeron:udp?endpoint=" + host + ":" + c.Opt("port", "40456"),
	}, nil
}

func (d *aeronDriver) stream(t int) int32 { return int32(1 + t) }

func (d *aeronDriver) client() (*aeron.Aeron, *aeron.Context, error) {
	ctx := aeron.NewContext().AeronDir(d.dir).MediaDriverTimeout(30 * time.Second)
	a, err := aeron.Connect(ctx)
	return a, ctx, err
}

// archiveOf connects an archive client to archive i.
func (d *aeronDriver) archiveOf(i int) (*archive.Archive, error) {
	opts := archive.DefaultOptions()
	opts.RequestChannel = d.ctlChan[i]
	opts.ResponseChannel = "aeron:udp?endpoint=" + d.self + ":0"
	opts.Timeout = 30 * time.Second
	ctx := aeron.NewContext().AeronDir(d.dir).MediaDriverTimeout(30 * time.Second)
	var a *archive.Archive
	var err error
	for range 60 {
		if a, err = archive.NewArchive(opts, ctx); err == nil {
			return a, nil
		}
		time.Sleep(2 * time.Second)
	}
	return nil, fmt.Errorf("archive %s: %w", d.ctlChan[i], err)
}

func (d *aeronDriver) Setup(ctx context.Context) error {
	arc, err := d.archiveOf(0)
	if err != nil {
		return err
	}
	defer arc.Close()
	for t := range d.cfg.Topics {
		if _, err := arc.StartRecording(d.pubChan, d.stream(t), false, false); err != nil {
			return fmt.Errorf("start recording stream %d: %w", d.stream(t), err)
		}
	}
	return nil
}

// recordingOf finds the recording of one session of a stream on archive arc.
func (d *aeronDriver) recordingOf(arc *archive.Archive, stream, session int32) (int64, error) {
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		recs, err := arc.ListRecordingsForUri(0, 1000, d.pubChan, stream)
		if err == nil {
			for _, r := range recs {
				if r.SessionId == session {
					return r.RecordingId, nil
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return 0, fmt.Errorf("no recording of stream %d session %d", stream, session)
}

type aeronPending struct {
	pos  int64
	done func(error)
}

type aeronPub struct {
	pub     *aeron.Publication
	rec     int64
	mu      sync.Mutex
	pending []aeronPending
}

type aeronProducer struct {
	a    *aeron.Aeron
	arc  *archive.Archive
	pubs []*aeronPub
	stop chan struct{}
	done chan struct{}
}

func (d *aeronDriver) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	a, _, err := d.client()
	if err != nil {
		return nil, err
	}
	arc, err := d.archiveOf(0)
	if err != nil {
		return nil, err
	}
	p := &aeronProducer{a: a, arc: arc, stop: make(chan struct{}), done: make(chan struct{})}
	for t := range d.cfg.Topics {
		pub, err := a.AddExclusivePublication(d.pubChan, d.stream(t))
		if err != nil {
			return nil, err
		}
		for i := 0; !pub.IsConnected(); i++ {
			if i > 3000 {
				return nil, fmt.Errorf("publication to %s stream %d never connected", d.pubChan, d.stream(t))
			}
			time.Sleep(10 * time.Millisecond)
		}
		rec, err := d.recordingOf(arc, d.stream(t), pub.SessionID())
		if err != nil {
			return nil, err
		}
		p.pubs = append(p.pubs, &aeronPub{pub: pub, rec: rec})
	}
	d.producers.Add(1)
	go p.acks()
	return p, nil
}

// acks releases the messages aeron-0 has recorded: it polls the recording positions.
func (p *aeronProducer) acks() {
	defer close(p.done)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-tick.C:
		}
		for _, ap := range p.pubs {
			ap.mu.Lock()
			n := len(ap.pending)
			ap.mu.Unlock()
			if n == 0 {
				continue
			}
			pos, err := p.arc.GetRecordingPosition(ap.rec)
			if err != nil {
				continue
			}
			ap.mu.Lock()
			i := 0
			for i < len(ap.pending) && ap.pending[i].pos <= pos {
				i++
			}
			done := ap.pending[:i]
			ap.pending = ap.pending[i:]
			ap.mu.Unlock()
			for _, x := range done {
				x.done(nil)
			}
		}
	}
}

func (p *aeronProducer) Send(m driver.Message, done func(error)) {
	ap := p.pubs[m.Topic]
	buf := aatomic.MakeBuffer(m.Value)
	for {
		pos := ap.pub.Offer(buf, 0, int32(len(m.Value)), nil)
		if pos > 0 {
			ap.mu.Lock()
			ap.pending = append(ap.pending, aeronPending{pos, done})
			ap.mu.Unlock()
			return
		}
		switch pos {
		case aeron.BackPressured, aeron.AdminAction, aeron.NotConnected:
			time.Sleep(20 * time.Microsecond)
		default:
			done(fmt.Errorf("aeron offer: %d", pos))
			return
		}
	}
}

func (p *aeronProducer) Flush() {}

func (p *aeronProducer) Close() error {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		left := 0
		for _, ap := range p.pubs {
			ap.mu.Lock()
			left += len(ap.pending)
			ap.mu.Unlock()
		}
		if left == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(p.stop)
	<-p.done
	for _, ap := range p.pubs {
		_ = ap.pub.Close()
	}
	_ = p.arc.Close()
	return p.a.Close()
}

// startReplication makes aeron-1 and aeron-2 replicate every recording of aeron-0, live.
func (d *aeronDriver) startReplication(recs []int64) {
	for i := 1; i < len(d.ctlChan); i++ {
		arc, err := d.archiveOf(i)
		if err != nil {
			log.Printf("aeron: replica %d: %v", i, err)
			continue
		}
		for _, r := range recs {
			if _, err := arc.Replicate(r, -1, 10, d.ctlChan[0], ""); err != nil {
				log.Printf("aeron: replica %d, recording %d: %v", i, r, err)
			}
		}
		// (the client stays open: closing it would not stop the replications, but keep it simple)
	}
}

func (d *aeronDriver) Consume(ctx context.Context, id int, h driver.Handler) error {
	a, _, err := d.client()
	if err != nil {
		return err
	}
	arc, err := d.archiveOf(0)
	if err != nil {
		return err
	}
	// every recording: one per (publisher, stream)
	var recs []int64
	want := int(d.producers.Load())
	for t := range d.cfg.Topics {
		deadline := time.Now().Add(60 * time.Second)
		for {
			rs, err := arc.ListRecordingsForUri(0, 1000, d.pubChan, d.stream(t))
			if err == nil && len(rs) >= want {
				for _, r := range rs {
					recs = append(recs, r.RecordingId)
				}
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("aeron: %d of %d recordings of stream %d", len(rs), want, d.stream(t))
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	d.replicate.Do(func() { d.startReplication(recs) })

	channel := "aeron:udp?endpoint=" + d.self + ":" + strconv.Itoa(40600+id)
	var subs []*aeron.Subscription
	for i, r := range recs {
		stream := int32(1000 + i)
		sub, err := a.AddSubscription(channel, stream)
		if err != nil {
			return err
		}
		if _, err := arc.StartReplay(r, 0, -1, channel, stream); err != nil {
			return fmt.Errorf("replay of recording %d: %w", r, err)
		}
		subs = append(subs, sub)
	}
	var mu sync.Mutex
	assembler := aeron.NewFragmentAssembler(func(buf *aatomic.Buffer, offset, length int32, _ *logbuffer.Header) {
		b := buf.GetBytesArray(offset, length)
		mu.Lock()
		h(b)
		mu.Unlock()
	}, 64*1024)
	go func() {
		defer a.Close()
		defer arc.Close()
		for ctx.Err() == nil {
			n := 0
			for _, s := range subs {
				n += s.Poll(assembler.OnFragment, 256)
			}
			if n == 0 {
				time.Sleep(20 * time.Microsecond)
			}
		}
	}()
	return nil
}

func (d *aeronDriver) Close() error { return nil }
