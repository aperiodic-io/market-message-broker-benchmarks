// Package drivers holds every broker driver; importing it registers them.
package drivers

import (
	"context"
	"sync"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// null delivers in process: the harness's own floor (generator, pacing, recording).
type null struct {
	mu   sync.Mutex
	subs []chan []byte
}

func init() {
	driver.Register("null", func(driver.Config) (driver.Driver, error) { return &null{}, nil })
}

func (n *null) Setup(context.Context) error { return nil }
func (n *null) Close() error                { return nil }

func (n *null) NewProducer(context.Context, int) (driver.Producer, error) {
	return nullProducer{n}, nil
}

func (n *null) Consume(ctx context.Context, _ int, h driver.Handler) error {
	ch := make(chan []byte, 1<<16)
	n.mu.Lock()
	n.subs = append(n.subs, ch)
	n.mu.Unlock()
	go func() {
		for {
			select {
			case v := <-ch:
				h(v)
			case <-ctx.Done():
				return
			}
		}
	}()
	return nil
}

type nullProducer struct{ n *null }

func (p nullProducer) Send(m driver.Message, done func(error)) {
	p.n.mu.Lock()
	subs := p.n.subs
	p.n.mu.Unlock()
	for _, s := range subs {
		s <- m.Value
	}
	done(nil)
}
func (nullProducer) Flush()       {}
func (nullProducer) Close() error { return nil }
