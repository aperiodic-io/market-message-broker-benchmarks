package drivers

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	iggy "github.com/apache/iggy/foreign/go/client"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// iggyDriver publishes to Apache Iggy (0.10, Viewstamped Replication).
//
// Topology: stream "md" with one topic per channel and -partitions partitions each,
// replication factor 3 and durability "replicated" (a send returns once the partition's VSR
// group committed it on a quorum, 2 of 3, without a stable-storage barrier). The Go SDK's
// SendMessages is synchronous, so each (shard, topic, partition) has a sender goroutine that
// collects using the common linger and byte target: one batch in flight per partition
// lane and shard, which keeps each symbol in order. Subscribers: one long poll per partition
// (up to 1000 messages, 100 ms wait), continuing from the last offset, storing nothing.
type iggyDriver struct {
	cfg driver.Config
	cl  iggcon.Client
}

func init() { driver.Register("iggy", newIggy) }

func iggyClient(ctx context.Context, c driver.Config) (iggcon.Client, error) {
	cl, err := iggy.NewIggyClient(iggy.WithTcp(
		tcp.WithServerAddress(c.Split()[0]),
		tcp.WithAutoLogin(tcp.NewUsernamePasswordCredentials(c.Opt("user", "iggy"), c.Opt("password", "iggy"))),
		tcp.WithNoDelay(true),
	))
	if err != nil {
		return nil, err
	}
	if err := cl.Connect(ctx); err != nil {
		return nil, err
	}
	return cl, nil
}

func newIggy(c driver.Config) (driver.Driver, error) {
	var cl iggcon.Client
	var err error
	for range 90 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		cl, err = iggyClient(ctx, c)
		cancel()
		if err == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return nil, err
	}
	return &iggyDriver{cfg: c, cl: cl}, nil
}

var iggyStream, _ = iggcon.NewIdentifier("md")

func (d *iggyDriver) topicID(t int) iggcon.Identifier {
	id, _ := iggcon.NewIdentifier(d.cfg.Topics[t])
	return id
}

func (d *iggyDriver) Setup(ctx context.Context) error {
	deadline := time.Now().Add(3 * time.Minute)
	_ = d.cl.DeleteStream(ctx, iggyStream)
	for {
		_, err := d.cl.CreateStream(ctx, "md", nil)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("create stream: %w", err)
		}
		time.Sleep(time.Second)
	}
	parts := uint32(d.cfg.Partitions)
	rf := uint32(d.cfg.Replicas)
	dur := iggcon.DurabilityReplicated
	if d.cfg.Opt("durability", "replicated") == "persisted" {
		dur = iggcon.DurabilityPersisted
	}
	// retention: a cap per topic, in segments small enough for Iggy to enforce it (it keeps at
	// least one sealed segment per partition)
	mb, _ := strconv.ParseUint(d.cfg.Opt("max_topic_mb", "1536"), 10, 64)
	size := mb << 20
	seg := uint64(64 << 20)
	for t := range d.cfg.Topics {
		for {
			_, err := d.cl.CreateTopic(ctx, iggyStream, d.cfg.Topics[t], &iggcon.TopicOptions{
				PartitionsCount: &parts, ReplicationFactor: &rf, Durability: &dur, MaxTopicSize: &size, SegmentSize: &seg,
			})
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("create topic %s: %w", d.cfg.Topics[t], err)
			}
			time.Sleep(time.Second)
		}
	}
	return nil
}

type iggyMsg struct {
	v    []byte
	done func(error)
}

type iggyProducer struct {
	cl       iggcon.Client
	lanes    [][]chan iggyMsg // [topic][partition]
	wg       sync.WaitGroup
	batching driver.Batching
}

func (d *iggyDriver) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	b, err := d.cfg.Batching()
	if err != nil {
		return nil, err
	}
	cl, err := iggyClient(ctx, d.cfg)
	if err != nil {
		return nil, err
	}
	p := &iggyProducer{cl: cl, batching: b}
	for t := range d.cfg.Topics {
		var row []chan iggyMsg
		for part := range d.cfg.Partitions {
			q := make(chan iggyMsg, 1<<14)
			row = append(row, q)
			p.wg.Add(1)
			go func(topic iggcon.Identifier, part uint32) {
				defer p.wg.Done()
				p.lane(topic, part, q)
			}(d.topicID(t), uint32(part))
		}
		p.lanes = append(p.lanes, row)
	}
	return p, nil
}

func (p *iggyProducer) lane(topic iggcon.Identifier, part uint32, q chan iggyMsg) {
	ctx := context.Background()
	partitioning := iggcon.PartitionId(part)
	r := batchReader[iggyMsg]{q: q, policy: p.batching, size: func(m iggyMsg) int { return len(m.v) }}
	for batch := r.next(); len(batch) > 0; batch = r.next() {
		msgs := make([]iggcon.IggyMessage, 0, len(batch))
		var err error
		for _, b := range batch {
			im, e := iggcon.NewIggyMessage(b.v)
			if e != nil {
				err = e
				break
			}
			msgs = append(msgs, im)
		}
		if err == nil {
			cctx, cancel := context.WithTimeout(ctx, 60*time.Second)
			_, err = p.cl.SendMessages(cctx, iggyStream, topic, partitioning, msgs)
			cancel()
		}
		for _, b := range batch {
			b.done(err)
		}
	}
}

func (p *iggyProducer) Send(m driver.Message, done func(error)) {
	p.lanes[m.Topic][m.Partition] <- iggyMsg{m.Value, done}
}

func (p *iggyProducer) Flush() {}

func (p *iggyProducer) Close() error {
	for _, row := range p.lanes {
		for _, q := range row {
			close(q)
		}
	}
	p.wg.Wait()
	return p.cl.Close()
}

func (d *iggyDriver) Consume(ctx context.Context, id int, h driver.Handler) error {
	cl, err := iggyClient(ctx, d.cfg)
	if err != nil {
		return err
	}
	var mu sync.Mutex
	consumer := iggcon.DefaultConsumer()
	opts := iggcon.WaitPollOptions(100 * time.Millisecond)
	opts.Count = 1000
	for t := range d.cfg.Topics {
		for part := range d.cfg.Partitions {
			go func(topic iggcon.Identifier, part uint32) {
				strategy := iggcon.FirstPollingStrategy()
				errs := 0
				for ctx.Err() == nil {
					pm, err := cl.PollMessages(ctx, iggyStream, topic, part, consumer, strategy, opts)
					if err != nil {
						if errs++; errs <= 3 || errs%1000 == 0 {
							log.Printf("iggy: poll %v/%d: %v (%d errors)", topic, part, err, errs)
						}
						time.Sleep(10 * time.Millisecond)
						continue
					}
					if next, ok := pm.Continuation(); ok {
						strategy = next
					}
					mu.Lock()
					for _, m := range pm.Messages {
						h(m.Payload)
					}
					mu.Unlock()
				}
			}(d.topicID(t), uint32(part))
		}
	}
	go func() { <-ctx.Done(); _ = cl.Close() }()
	return nil
}

func (d *iggyDriver) Close() error { return d.cl.Close() }
