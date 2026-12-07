package drivers

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// natsJS publishes to NATS JetStream.
//
// Topology: one stream per (channel, partition), "md_trades_3" capturing "md.trades.3.>", each
// replicated on 3 servers (a JetStream stream acks once its Raft group has a quorum: 2 of 3).
// A message goes to subject md.<channel>.<partition>.<SYMBOL>. Publishes are async with
// up to 16k outstanding per producer. Each subscriber reads every stream with an ordered
// (ephemeral, flow-controlled, no-ack) consumer from the first message.
type natsJS struct {
	cfg      driver.Config
	nc       *nats.Conn
	js       jetstream.JetStream
	prefixes [][]string
}

func init() { driver.Register("nats", newNATS) }

func newNATS(c driver.Config) (driver.Driver, error) {
	nc, js, err := natsConnect(c)
	if err != nil {
		return nil, err
	}
	n := &natsJS{cfg: c, nc: nc, js: js}
	for _, topic := range c.Topics {
		row := make([]string, c.Partitions)
		for i := range row {
			row[i] = topic + "." + strconv.Itoa(i) + "."
		}
		n.prefixes = append(n.prefixes, row)
	}
	return n, nil
}

func natsConnect(c driver.Config) (*nats.Conn, jetstream.JetStream, error) {
	urls := make([]string, 0)
	for _, b := range c.Split() {
		urls = append(urls, "nats://"+b)
	}
	nc, err := nats.Connect(strings.Join(urls, ","), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second))
	if err != nil {
		return nil, nil, err
	}
	// The benchmark permits 200k unacknowledged messages across producers.
	// A smaller per-client cap can fail an otherwise backpressured run early.
	opts := []jetstream.JetStreamOpt{jetstream.WithPublishAsyncMaxPending(1 << 18)}
	if raw := c.Opt("publish_timeout", ""); raw != "" {
		timeout, parseErr := time.ParseDuration(raw)
		if parseErr != nil || timeout <= 0 {
			nc.Close()
			return nil, nil, fmt.Errorf("publish_timeout must be a positive duration: %q", raw)
		}
		opts = append(opts, jetstream.WithPublishAsyncTimeout(timeout))
	}
	js, err := jetstream.New(nc, opts...)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return nc, js, nil
}

func (n *natsJS) streamName(t, p int) string {
	return strings.ReplaceAll(n.cfg.Topics[t], ".", "_") + "_" + strconv.Itoa(p)
}

func (n *natsJS) subject(t, p int) string { return n.cfg.Topics[t] + "." + strconv.Itoa(p) }

func (n *natsJS) Setup(ctx context.Context) error {
	maxBytes, _ := strconv.ParseInt(n.cfg.Opt("max_bytes", "1000000000"), 10, 64)
	deadline := time.Now().Add(3 * time.Minute)
	for t := range n.cfg.Topics {
		for p := range n.cfg.Partitions {
			name := n.streamName(t, p)
			_ = n.js.DeleteStream(ctx, name)
			for {
				_, err := n.js.CreateStream(ctx, jetstream.StreamConfig{
					Name: name, Subjects: []string{n.subject(t, p) + ".>"}, Replicas: n.cfg.Replicas,
					Storage: jetstream.FileStorage, Retention: jetstream.LimitsPolicy, MaxBytes: maxBytes,
					Discard: jetstream.DiscardOld, Duplicates: 2 * time.Minute,
				})
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					return fmt.Errorf("create %s: %w", name, err)
				}
				time.Sleep(time.Second)
			}
		}
	}
	return nil
}

func (n *natsJS) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	nc, js, err := natsConnect(n.cfg)
	if err != nil {
		return nil, err
	}
	p := &natsProducer{n: n, nc: nc, js: js, acks: make(chan natsPending, 1<<16), reaped: make(chan struct{}), stopping: make(chan struct{})}
	go p.reap()
	return p, nil
}

type natsPending struct {
	f    jetstream.PubAckFuture
	done func(error)
}

type natsProducer struct {
	n        *natsJS
	nc       *nats.Conn
	js       jetstream.JetStream
	acks     chan natsPending
	reaped   chan struct{}
	stopping chan struct{}
}

func (p *natsProducer) Send(m driver.Message, done func(error)) {
	subj := p.n.prefixes[m.Topic][m.Partition] + string(m.Key)
	var opts []jetstream.PublishOpt
	if m.DedupID != nil {
		// JetStream drops a message whose Nats-Msg-Id it has seen within the stream's window
		opts = append(opts, jetstream.WithMsgID(string(m.DedupID)))
	}
	f, err := p.js.PublishAsync(subj, m.Value, opts...)
	if err != nil {
		done(err)
		return
	}
	p.acks <- natsPending{f, done}
}

// reap reports the acks in publish order (JetStream acks a connection's publishes in order
// per stream; waiting in order costs at most the reordering between streams).
func (p *natsProducer) reap() {
	defer close(p.reaped)
	for a := range p.acks {
		select {
		case <-a.f.Ok():
			a.done(nil)
		case err := <-a.f.Err():
			a.done(natsDedupErr(err))
		case <-p.stopping:
			a.done(fmt.Errorf("nats: producer closed before acknowledgement"))
		}
	}
}

// natsDedupErr maps "duplicate message id is in process" (JetStream error 10158: the other
// feed's copy of this message is still being replicated) to success: the stream holds the
// message once, which is what deduplication is for. A duplicate that arrives after the first
// copy committed is acked with Duplicate set instead, which is already a success.
func natsDedupErr(err error) error {
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode == 10158 {
		return nil
	}
	return err
}

func (p *natsProducer) Close() error {
	select {
	case <-p.js.PublishAsyncComplete():
	case <-time.After(30 * time.Second):
		close(p.stopping)
	}
	close(p.acks)
	p.nc.Close()
	<-p.reaped
	return nil
}

func (n *natsJS) Consume(ctx context.Context, id int, h driver.Handler) error {
	nc, js, err := natsConnect(n.cfg)
	if err != nil {
		return err
	}
	var ccs []jetstream.ConsumeContext
	for t := range n.cfg.Topics {
		for p := range n.cfg.Partitions {
			c, err := js.OrderedConsumer(ctx, n.streamName(t, p), jetstream.OrderedConsumerConfig{DeliverPolicy: jetstream.DeliverAllPolicy})
			if err != nil {
				return err
			}
			cc, err := c.Consume(func(m jetstream.Msg) { h(m.Data()) }, jetstream.PullMaxMessages(4096))
			if err != nil {
				return err
			}
			ccs = append(ccs, cc)
		}
	}
	go func() {
		<-ctx.Done()
		for _, cc := range ccs {
			cc.Stop()
		}
		nc.Close()
	}()
	return nil
}

func (n *natsJS) Close() error { n.nc.Close(); return nil }
