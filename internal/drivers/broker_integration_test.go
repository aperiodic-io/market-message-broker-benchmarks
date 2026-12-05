package drivers

import (
	"context"
	"encoding/binary"
	"os"
	"testing"
	"time"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/gen"
)

// Run against a disposable cluster: setup replaces the named test topics.
// BROKER_TEST_SYSTEM and BROKER_TEST_BROKERS opt in; normal unit tests skip it.
func TestBrokerBatchingIntegration(t *testing.T) {
	system := os.Getenv("BROKER_TEST_SYSTEM")
	if system == "" {
		t.Skip("set BROKER_TEST_SYSTEM and BROKER_TEST_BROKERS for a disposable cluster")
	}
	for _, policy := range []struct {
		name string
		opts map[string]string
	}{
		{"defaults", nil},
		{"larger-batches", map[string]string{"linger": "5ms", "batch_bytes": "1048576"}},
		{"zero-linger", map[string]string{"linger": "0", "batch_bytes": "65536"}},
	} {
		t.Run(policy.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
			defer cancel()
			c := driver.Config{Brokers: os.Getenv("BROKER_TEST_BROKERS"), Topics: []string{"batching.trades", "batching.quotes", "batching.l2"},
				Partitions: 2, Consumers: 1, Replicas: 3, AckReplicas: 2, Options: policy.opts}
			d, err := driver.New(system, c)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			if err := d.Setup(ctx); err != nil {
				t.Fatal(err)
			}
			const count = 2500
			const marker = uint64(0x6261746368617564)
			received := make(chan uint64, count*2)
			if err := d.Consume(ctx, 0, func(v []byte) {
				if len(v) >= gen.HeaderLen+16 && binary.LittleEndian.Uint64(v[gen.HeaderLen:]) == marker {
					received <- binary.LittleEndian.Uint64(v[gen.HeaderLen+8:])
				}
			}); err != nil {
				t.Fatal(err)
			}
			var producers []driver.Producer
			closed := false
			defer func() {
				if !closed {
					for _, p := range producers {
						_ = p.Close()
					}
				}
			}()
			for id := range 3 {
				p, err := d.NewProducer(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				producers = append(producers, p)
			}
			acked := make(chan error, count*2)
			for i := range count {
				v := make([]byte, 8192)
				binary.LittleEndian.PutUint64(v[8:], uint64(i+1))
				v[20] = byte(i % 3)
				binary.LittleEndian.PutUint64(v[gen.HeaderLen:], marker)
				binary.LittleEndian.PutUint64(v[gen.HeaderLen+8:], uint64(i))
				producers[i%len(producers)].Send(driver.Message{Topic: i % 3, Partition: i % 2, Key: []byte("symbol"), Value: v}, func(err error) { acked <- err })
			}
			for _, p := range producers {
				if err := p.Close(); err != nil {
					t.Error(err)
				}
			}
			closed = true
			for range count {
				select {
				case err := <-acked:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal("missing acknowledgments", ctx.Err())
				}
			}
			if len(acked) != 0 {
				t.Fatal("duplicate acknowledgment callbacks")
			}
			seen := map[uint64]bool{}
			for range count {
				select {
				case id := <-received:
					if id >= count || seen[id] {
						t.Fatalf("invalid or duplicate delivery: %d", id)
					}
					seen[id] = true
				case <-ctx.Done():
					t.Fatalf("received %d/%d: %v", len(seen), count, ctx.Err())
				}
			}
			cancel()
		})
	}
}
