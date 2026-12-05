package drivers

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/message"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// rabbitStreams publishes to RabbitMQ Streams over the stream protocol (port 5552).
//
// Topology: one stream per (channel, partition), "md.trades-3" (what a super stream is made
// of), each replicated on the 3 nodes (initial cluster size = cluster size); a publish is
// confirmed once a majority of the replicas has it. Producer: one per stream and shard with
// explicit BatchSend using the common linger and byte target, no sub-entry compression.
// Subscribers: one consumer per
// stream from the first offset.
type rabbitStreams struct {
	cfg driver.Config
	env *stream.Environment
}

func init() { driver.Register("rabbitmq", newRabbit) }

func rabbitEnv(c driver.Config) (*stream.Environment, error) {
	var uris []string
	for _, b := range c.Split() {
		uris = append(uris, "rabbitmq-stream://guest:guest@"+b+"/")
	}
	return stream.NewEnvironment(stream.NewEnvironmentOptions().SetUris(uris).
		SetMaxProducersPerClient(32).SetMaxConsumersPerClient(32).SetRPCTimeout(30 * time.Second).
		SetRequestedMaxFrameSize(4 << 20))
}

func newRabbit(c driver.Config) (driver.Driver, error) {
	var env *stream.Environment
	var err error
	for range 90 {
		if env, err = rabbitEnv(c); err == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return nil, err
	}
	return &rabbitStreams{cfg: c, env: env}, nil
}

func (r *rabbitStreams) name(t, p int) string { return fmt.Sprintf("%s-%d", r.cfg.Topics[t], p) }

func (r *rabbitStreams) Setup(ctx context.Context) error {
	deadline := time.Now().Add(3 * time.Minute)
	for t := range r.cfg.Topics {
		for p := range r.cfg.Partitions {
			n := r.name(t, p)
			_ = r.env.DeleteStream(n)
			for {
				mb, _ := strconv.ParseInt(r.cfg.Opt("max_mb", "1024"), 10, 64)
				err := r.env.DeclareStream(n, stream.NewStreamOptions().
					SetMaxLengthBytes(stream.ByteCapacity{}.MB(mb)).SetMaxSegmentSizeBytes(stream.ByteCapacity{}.MB(min(100, max(8, mb/4)))))
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					return fmt.Errorf("declare %s: %w", n, err)
				}
				time.Sleep(time.Second)
			}
		}
	}
	return nil
}

type rabbitProducer struct {
	ps      [][]*stream.Producer // [topic][partition]
	lanes   [][]chan rabbitMsg
	wg      sync.WaitGroup
	mu      sync.Mutex
	pending map[message.StreamMessage]func(error)
	env     *stream.Environment
}

func (r *rabbitStreams) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	b, err := r.cfg.Batching()
	if err != nil {
		return nil, err
	}
	env, err := rabbitEnv(r.cfg)
	if err != nil {
		return nil, err
	}
	rp := &rabbitProducer{pending: map[message.StreamMessage]func(error){}, env: env}
	for t := range r.cfg.Topics {
		var row []*stream.Producer
		var lanes []chan rabbitMsg
		for p := range r.cfg.Partitions {
			pr, err := env.NewProducer(r.name(t, p), stream.NewProducerOptions().SetQueueSize(10000).
				SetClientProvidedName(fmt.Sprintf("shard-%d", id)))
			if err != nil {
				return nil, err
			}
			go rp.confirms(pr.NotifyPublishConfirmation())
			row = append(row, pr)
			q := make(chan rabbitMsg, 1<<14)
			lanes = append(lanes, q)
			rp.wg.Add(1)
			go func() { defer rp.wg.Done(); rp.lane(pr, q, b) }()
		}
		rp.ps = append(rp.ps, row)
		rp.lanes = append(rp.lanes, lanes)
	}
	return rp, nil
}

func (rp *rabbitProducer) confirms(ch stream.ChannelPublishConfirm) {
	for batch := range ch {
		rp.mu.Lock()
		for _, c := range batch {
			done := rp.pending[c.GetMessage()]
			delete(rp.pending, c.GetMessage())
			if done == nil {
				continue
			}
			if c.IsConfirmed() {
				done(nil)
			} else {
				done(fmt.Errorf("not confirmed: %v", c.GetError()))
			}
		}
		rp.mu.Unlock()
	}
}

type rabbitMsg struct {
	v    []byte
	done func(error)
}

func (rp *rabbitProducer) Send(m driver.Message, done func(error)) {
	rp.lanes[m.Topic][m.Partition] <- rabbitMsg{m.Value, done}
}

func (rp *rabbitProducer) lane(pr *stream.Producer, q <-chan rabbitMsg, b driver.Batching) {
	r := batchReader[rabbitMsg]{q: q, policy: b, size: func(m rabbitMsg) int { return len(m.v) }}
	for batch := r.next(); len(batch) > 0; batch = r.next() {
		msgs := make([]message.StreamMessage, 0, len(batch))
		rp.mu.Lock()
		for _, m := range batch {
			msg := amqp.NewMessage(m.v)
			rp.pending[msg] = m.done
			msgs = append(msgs, msg)
		}
		rp.mu.Unlock()
		if err := pr.BatchSend(msgs); err != nil {
			// SDK failures can also trigger a confirmation. Remove callbacks under
			// the same lock as confirms so each message completes exactly once.
			var failed []func(error)
			rp.mu.Lock()
			for _, msg := range msgs {
				if done := rp.pending[msg]; done != nil {
					delete(rp.pending, msg)
					failed = append(failed, done)
				}
			}
			rp.mu.Unlock()
			for _, done := range failed {
				done(err)
			}
		}
	}
}

func (rp *rabbitProducer) Flush() {}

func (rp *rabbitProducer) Close() error {
	for _, row := range rp.lanes {
		for _, q := range row {
			close(q)
		}
	}
	rp.wg.Wait()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		rp.mu.Lock()
		n := len(rp.pending)
		rp.mu.Unlock()
		if n == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, row := range rp.ps {
		for _, p := range row {
			_ = p.Close()
		}
	}
	return rp.env.Close()
}

func (r *rabbitStreams) Consume(ctx context.Context, id int, h driver.Handler) error {
	env, err := rabbitEnv(r.cfg)
	if err != nil {
		return err
	}
	var mu sync.Mutex
	var cs []*stream.Consumer
	for t := range r.cfg.Topics {
		for p := range r.cfg.Partitions {
			c, err := env.NewConsumer(r.name(t, p), func(_ stream.ConsumerContext, m *amqp.Message) {
				mu.Lock()
				for _, d := range m.Data {
					h(d)
				}
				mu.Unlock()
			}, stream.NewConsumerOptions().SetOffset(stream.OffsetSpecification{}.First()).
				SetClientProvidedName(fmt.Sprintf("sub-%d", id)).SetCRCCheck(false))
			if err != nil {
				return err
			}
			cs = append(cs, c)
		}
	}
	go func() {
		<-ctx.Done()
		for _, c := range cs {
			_ = c.Close()
		}
		_ = env.Close()
	}()
	return nil
}

func (r *rabbitStreams) Close() error { return r.env.Close() }
