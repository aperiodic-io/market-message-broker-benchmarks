package drivers

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// kafka speaks the Kafka protocol with franz-go: Apache Kafka, Redpanda, and anything
// Kafka-compatible.
//
// Producer: acks=all (the leader waits for the in-sync replicas, and the topic's
// min.insync.replicas is the number of acked copies), idempotent, records partitioned by
// symbol, no compression, linger 1 ms (the benchmark's batching window for every client that
// has one; Kafka 4's own Java client defaults to 5 ms). Consumer: direct assignment of every partition, from the start, no group.
type kafka struct {
	cfg   driver.Config
	admin *kgo.Client
}

func init() {
	driver.Register("kafka", newKafka)
	driver.Register("redpanda", newKafka)
}

func newKafka(c driver.Config) (driver.Driver, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Split()...))
	if err != nil {
		return nil, err
	}
	return &kafka{cfg: c, admin: cl}, nil
}

func (k *kafka) Setup(ctx context.Context) error {
	adm := kadm.NewClient(k.admin)
	deadline := time.Now().Add(3 * time.Minute)
	for {
		if _, err := adm.ListBrokers(ctx); err == nil {
			break
		} else if time.Now().After(deadline) {
			return err
		}
		time.Sleep(time.Second)
	}
	_, _ = adm.DeleteTopics(ctx, k.cfg.Topics...)
	time.Sleep(2 * time.Second)
	configs := map[string]*string{
		"min.insync.replicas": ptr(strconv.Itoa(k.cfg.AckReplicas)),
		"retention.bytes":     ptr(k.cfg.Opt("retention.bytes", "4000000000")),
		"cleanup.policy":      ptr("delete"),
	}
	for _, kv := range strings.Split(k.cfg.Opt("topic.config", ""), ";") {
		if a, b, ok := strings.Cut(kv, ":"); ok {
			configs[a] = ptr(b)
		}
	}
	for {
		res, err := adm.CreateTopics(ctx, int32(k.cfg.Partitions), int16(k.cfg.Replicas), configs, k.cfg.Topics...)
		if err == nil {
			err = res.Error()
		}
		if err == nil || errors.Is(err, kerr.TopicAlreadyExists) {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("create topics: %w", err)
		}
		time.Sleep(2 * time.Second)
	}
	// Wait until a produce to every partition succeeds.
	p, err := k.client(nil)
	if err != nil {
		return err
	}
	defer p.Close()
	for {
		var recs []*kgo.Record
		for _, t := range k.cfg.Topics {
			for i := range k.cfg.Partitions {
				recs = append(recs, &kgo.Record{Topic: t, Partition: int32(i), Value: []byte("warmup")})
			}
		}
		if err := p.ProduceSync(ctx, recs...).FirstErr(); err == nil {
			return nil
		} else if time.Now().After(deadline) {
			return fmt.Errorf("first produce: %w", err)
		}
		time.Sleep(time.Second)
	}
}

func (k *kafka) client(extra []kgo.Opt) (*kgo.Client, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(k.cfg.Split()...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.ProducerLinger(time.Millisecond),
		kgo.MaxBufferedRecords(1 << 20),
		kgo.ProducerBatchMaxBytes(1 << 20),
	}
	if v := k.cfg.Opt("linger", ""); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.ProducerLinger(d))
	}
	return kgo.NewClient(append(opts, extra...)...)
}

func (k *kafka) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	cl, err := k.client(nil)
	if err != nil {
		return nil, err
	}
	return &kafkaProducer{cl: cl, topics: k.cfg.Topics}, nil
}

func (k *kafka) Consume(ctx context.Context, id int, h driver.Handler) error {
	offsets := map[string]map[int32]kgo.Offset{}
	for _, t := range k.cfg.Topics {
		offsets[t] = map[int32]kgo.Offset{}
		for i := range k.cfg.Partitions {
			offsets[t][int32(i)] = kgo.NewOffset().AtStart()
		}
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(k.cfg.Split()...),
		kgo.ConsumePartitions(offsets),
		kgo.FetchMaxWait(500*time.Millisecond),
		kgo.FetchMaxBytes(32<<20),
	)
	if err != nil {
		return err
	}
	go func() {
		defer cl.Close()
		for ctx.Err() == nil {
			fs := cl.PollFetches(ctx)
			fs.EachRecord(func(r *kgo.Record) { h(r.Value) })
		}
	}()
	return nil
}

func (k *kafka) Close() error { k.admin.Close(); return nil }

type kafkaProducer struct {
	cl     *kgo.Client
	topics []string
}

func (p *kafkaProducer) Send(m driver.Message, done func(error)) {
	p.cl.Produce(context.Background(), &kgo.Record{Topic: p.topics[m.Topic], Partition: int32(m.Partition), Key: m.Key, Value: m.Value},
		func(_ *kgo.Record, err error) { done(err) })
}

func (p *kafkaProducer) Flush() {}

func (p *kafkaProducer) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = p.cl.Flush(ctx)
	p.cl.Close()
	return nil
}

func ptr[T any](v T) *T { return &v }
