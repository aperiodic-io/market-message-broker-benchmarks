package drivers

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// valkeyStreams publishes to Valkey (Redis) Streams.
//
// Topology: a primary and two replicas (asynchronous replication, AOF with fsync every
// second). One stream key per (channel, partition), "md.trades:3", capped with
// XADD MAXLEN ~ (in memory). Each producer shard collects using the common linger and byte
// target, then pipelines XADDs followed
// by WAIT <ack-replicas - 1>, so a batch counts as acknowledged once one replica has it as well
// as the primary (2 copies). One batch in flight per shard, which keeps each symbol in order.
// Subscribers: XREAD BLOCK over every stream key, on the primary.
type valkeyStreams struct {
	cfg    driver.Config
	client valkey.Client
	maxLen string
}

func init() { driver.Register("valkey", newValkey) }

func valkeyClient(c driver.Config) (valkey.Client, error) {
	return valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{c.Split()[0]}, ForceSingleClient: true, DisableCache: true,
		BlockingPoolSize: 64, ConnWriteTimeout: 30 * time.Second,
	})
}

func newValkey(c driver.Config) (driver.Driver, error) {
	var cl valkey.Client
	var err error
	for range 60 {
		if cl, err = valkeyClient(c); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		return nil, err
	}
	return &valkeyStreams{cfg: c, client: cl, maxLen: c.Opt("maxlen", "200000")}, nil
}

func (v *valkeyStreams) key(t, p int) string { return v.cfg.Topics[t] + ":" + strconv.Itoa(p) }

func (v *valkeyStreams) Setup(ctx context.Context) error {
	deadline := time.Now().Add(2 * time.Minute)
	for {
		n, err := v.client.Do(ctx, v.client.B().Wait().Numreplicas(int64(v.cfg.Replicas-1)).Timeout(1000).Build()).AsInt64()
		if err == nil && n >= int64(v.cfg.Replicas-1) {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("replicas not connected: %d %v", n, err)
		}
		time.Sleep(time.Second)
	}
	for t := range v.cfg.Topics {
		for p := range v.cfg.Partitions {
			if err := v.client.Do(ctx, v.client.B().Del().Key(v.key(t, p)).Build()).Error(); err != nil {
				return err
			}
		}
	}
	return nil
}

type valkeyMsg struct {
	key  string
	v    []byte
	done func(error)
}

type valkeyProducer struct {
	v        *valkeyStreams
	cl       valkey.Client
	q        chan valkeyMsg
	stop     chan struct{}
	batching driver.Batching
}

func (v *valkeyStreams) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	b, err := v.cfg.Batching()
	if err != nil {
		return nil, err
	}
	cl, err := valkeyClient(v.cfg)
	if err != nil {
		return nil, err
	}
	p := &valkeyProducer{v: v, cl: cl, batching: b, q: make(chan valkeyMsg, 1<<16), stop: make(chan struct{})}
	go p.run()
	return p, nil
}

func (p *valkeyProducer) run() {
	defer close(p.stop)
	ctx := context.Background()
	replicas := int64(p.v.cfg.AckReplicas - 1)
	r := batchReader[valkeyMsg]{q: p.q, policy: p.batching, size: func(m valkeyMsg) int { return len(m.v) }}
	for batch := r.next(); len(batch) > 0; batch = r.next() {
		cmds := make(valkey.Commands, 0, len(batch)+1)
		for _, m := range batch {
			cmds = append(cmds, p.cl.B().Xadd().Key(m.key).Maxlen().Almost().Threshold(p.v.maxLen).Id("*").
				FieldValue().FieldValue("d", valkey.BinaryString(m.v)).Build())
		}
		cmds = append(cmds, p.cl.B().Wait().Numreplicas(replicas).Timeout(10000).Build())
		res := p.cl.DoMulti(ctx, cmds...)
		var err error
		for _, r := range res[:len(batch)] {
			if e := r.Error(); e != nil && err == nil {
				err = e
			}
		}
		if err == nil {
			if n, e := res[len(batch)].AsInt64(); e != nil {
				err = e
			} else if n < replicas {
				err = fmt.Errorf("WAIT: %d of %d replicas", n, replicas)
			}
		}
		for _, m := range batch {
			m.done(err)
		}
	}
}

func (p *valkeyProducer) Send(m driver.Message, done func(error)) {
	p.q <- valkeyMsg{p.v.key(m.Topic, m.Partition), m.Value, done}
}

func (p *valkeyProducer) Flush() {}

func (p *valkeyProducer) Close() error {
	close(p.q)
	<-p.stop
	p.cl.Close()
	return nil
}

func (v *valkeyStreams) Consume(ctx context.Context, id int, h driver.Handler) error {
	cl, err := valkeyClient(v.cfg)
	if err != nil {
		return err
	}
	var keys []string
	ids := map[string]string{}
	for t := range v.cfg.Topics {
		for p := range v.cfg.Partitions {
			keys = append(keys, v.key(t, p))
			ids[v.key(t, p)] = "0"
		}
	}
	go func() {
		defer cl.Close()
		for ctx.Err() == nil {
			cur := make([]string, len(keys))
			for i, k := range keys {
				cur[i] = ids[k]
			}
			res, err := cl.Do(ctx, cl.B().Xread().Count(4096).Block(500).Streams().Key(keys...).Id(cur...).Build()).AsXRead()
			if err != nil {
				if !valkey.IsValkeyNil(err) && ctx.Err() == nil {
					time.Sleep(10 * time.Millisecond)
				}
				continue
			}
			for k, entries := range res {
				for _, e := range entries {
					if d, ok := e.FieldValues["d"]; ok {
						h([]byte(d))
					}
					ids[k] = e.ID
				}
			}
		}
	}()
	return nil
}

func (v *valkeyStreams) Close() error { v.client.Close(); return nil }
