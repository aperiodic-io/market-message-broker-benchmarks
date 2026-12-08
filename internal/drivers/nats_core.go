package drivers

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
	"github.com/nats-io/nats.go"
)

// Core NATS is a non-durable baseline. A successful Publish only means the
// client accepted the bytes, not that any server or subscriber received them.
type natsCore struct{ cfg driver.Config }

func init() {
	driver.Register("nats-core", func(c driver.Config) (driver.Driver, error) { return &natsCore{cfg: c}, nil })
}
func (n *natsCore) connect() (*nats.Conn, error) {
	urls := make([]string, 0, len(n.cfg.Split()))
	for _, b := range n.cfg.Split() {
		urls = append(urls, "nats://"+b)
	}
	return nats.Connect(strings.Join(urls, ","), nats.MaxReconnects(-1), nats.ReconnectWait(time.Second))
}
func (n *natsCore) Setup(context.Context) error { return nil }
func (n *natsCore) NewProducer(context.Context, int) (driver.Producer, error) {
	nc, err := n.connect()
	if err != nil {
		return nil, err
	}
	p := &natsCoreProducer{nc: nc}
	for _, topic := range n.cfg.Topics {
		row := make([]string, n.cfg.Partitions)
		for part := range row {
			row[part] = topic + "." + strconv.Itoa(part) + "."
		}
		p.prefixes = append(p.prefixes, row)
	}
	return p, nil
}
func (n *natsCore) Consume(ctx context.Context, id int, h driver.Handler) error {
	nc, err := n.connect()
	if err != nil {
		return err
	}
	for _, topic := range n.cfg.Topics {
		if _, err = nc.Subscribe(topic+".>", func(m *nats.Msg) { h(m.Data) }); err != nil {
			nc.Close()
			return err
		}
	}
	if err = nc.FlushTimeout(10 * time.Second); err != nil {
		nc.Close()
		return err
	}
	go func() { <-ctx.Done(); nc.Close() }()
	return nil
}
func (n *natsCore) Close() error { return nil }

type natsCoreProducer struct {
	nc       *nats.Conn
	prefixes [][]string
}

// Core NATS has no publish acknowledgement; do not report client-buffer
// acceptance as broker acknowledgement latency.
func (*natsCoreProducer) AckTimesUnreliable() {}

func (p *natsCoreProducer) Send(m driver.Message, done func(error)) {
	done(p.nc.Publish(p.prefixes[m.Topic][m.Partition]+string(m.Key), m.Value))
}
func (p *natsCoreProducer) Close() error {
	err := p.nc.FlushTimeout(30 * time.Second)
	p.nc.Close()
	return err
}
