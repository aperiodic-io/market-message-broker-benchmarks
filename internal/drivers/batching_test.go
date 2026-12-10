package drivers

import (
	"reflect"
	"testing"
	"time"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestEveryDriverRejectsInvalidBatchingBeforeConnecting(t *testing.T) {
	for _, name := range driver.Names() {
		for _, options := range []map[string]string{{"linger": "-1ms"}, {"batch_bytes": "0"}} {
			if _, err := driver.New(name, driver.Config{Options: options}); err == nil {
				t.Errorf("%s accepted %v", name, options)
			}
		}
	}
}

func TestLeader0BatchLimitDoesNotConstrainOtherDrivers(t *testing.T) {
	cfg := driver.Config{Options: map[string]string{"batch_bytes": "2097152"}}
	if _, err := cfg.Normalize(); err != nil {
		t.Fatalf("common batching rejected a 2 MiB target: %v", err)
	}
	if _, err := newLeader0(cfg); err == nil {
		t.Fatal("Leader0 accepted a target above its SDK limit")
	}
	cfg.Options = map[string]string{"batch_records": "8192"}
	if _, err := cfg.Normalize(); err != nil {
		t.Fatalf("common batching rejected an 8192-record target: %v", err)
	}
	if _, err := newLeader0(cfg); err == nil {
		t.Fatal("Leader0 accepted a record limit above its SDK limit")
	}
}

func TestBatchReaderHonorsCustomRecordLimit(t *testing.T) {
	q := make(chan int, 5)
	for i := 0; i < 5; i++ {
		q <- i
	}
	close(q)
	r := batchReader[int]{q: q, policy: driver.Batching{MaxBytes: 100, MaxRecords: 3}, size: func(int) int { return 1 }}
	if got := r.next(); !reflect.DeepEqual(got, []int{0, 1, 2}) {
		t.Fatalf("first batch: %v", got)
	}
	if got := r.next(); !reflect.DeepEqual(got, []int{3, 4}) {
		t.Fatalf("second batch: %v", got)
	}
}

func TestBatchReaderPreservesOrderAndLimits(t *testing.T) {
	for _, linger := range []time.Duration{0, time.Hour} {
		q := make(chan string, 5)
		for _, v := range []string{"aa", "bbb", "c", "oversized", "dd"} {
			q <- v
		}
		close(q)
		r := batchReader[string]{q: q, policy: driver.Batching{Linger: linger, MaxBytes: 4}, size: func(s string) int { return len(s) }}
		var got [][]string
		for b := r.next(); len(b) > 0; b = r.next() {
			got = append(got, b)
		}
		want := [][]string{{"aa"}, {"bbb", "c"}, {"oversized"}, {"dd"}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("linger %v: got %v, want %v", linger, got, want)
		}
	}
}

func TestBatchReaderLingerAndClose(t *testing.T) {
	q := make(chan int, 3)
	q <- 1
	r := batchReader[int]{q: q, policy: driver.Batching{Linger: 20 * time.Millisecond, MaxBytes: 10}, size: func(int) int { return 1 }}
	start := time.Now()
	if got := r.next(); !reflect.DeepEqual(got, []int{1}) {
		t.Fatal(got)
	}
	if elapsed := time.Since(start); elapsed < r.policy.Linger {
		t.Fatalf("flushed before linger: %v", elapsed)
	}
	q <- 2
	q <- 3
	close(q)
	if got := r.next(); !reflect.DeepEqual(got, []int{2, 3}) {
		t.Fatalf("close lost records: %v", got)
	}
	if got := r.next(); got != nil {
		t.Fatal(got)
	}
}

func TestBatchReaderZeroLingerAndSafetyCeiling(t *testing.T) {
	q := make(chan int, 5000)
	for i := range 5000 {
		q <- i
	}
	r := batchReader[int]{q: q, policy: driver.Batching{MaxBytes: 1 << 20}, size: func(int) int { return 1 }}
	if n := len(r.next()); n != 4096 {
		t.Fatalf("safety ceiling: %d", n)
	}
	if n := len(r.next()); n != 904 {
		t.Fatalf("zero linger did not drain immediately: %d", n)
	}
	close(q)
}

func TestNativeProducerPolicies(t *testing.T) {
	for _, linger := range []string{"0", "1ms", "5ms"} {
		c, err := (driver.Config{Topics: []string{"test"}, Options: map[string]string{"linger": linger, "batch_bytes": "65536"}}).Normalize()
		if err != nil {
			t.Fatal(err)
		}
		b, _ := c.Batching()
		for _, system := range []string{"kafka", "redpanda"} {
			d, err := driver.New(system, c)
			if err != nil {
				t.Fatal(err)
			}
			k := d.(*kafka)
			cl, err := k.client(nil)
			if err != nil {
				t.Fatal(err)
			}
			if got := cl.OptValue(kgo.ProducerLinger); got != b.Linger {
				t.Errorf("%s linger %v != %v", system, got, b.Linger)
			}
			if got := cl.OptValue(kgo.ProducerBatchMaxBytes); got != int32(b.MaxBytes) {
				t.Errorf("%s batch bytes %v != %v", system, got, b.MaxBytes)
			}
			cl.Close()
			d.Close()
		}
		p := &pulsarDriver{cfg: c}
		opts, err := p.producerOptions(0, "test")
		if err != nil {
			t.Fatal(err)
		}
		if opts.BatchingMaxPublishDelay != b.Linger || opts.BatchingMaxSize != uint(b.MaxBytes) || opts.DisableBatching != (b.Linger == 0) || !opts.DisableBlockIfQueueFull {
			t.Fatalf("pulsar does not honor policy: %+v", opts)
		}
		f, err := newLeader0(c)
		if err != nil {
			t.Fatal(err)
		}
		if f.(*leader0Driver).batching != b {
			t.Fatal("leader0 does not honor policy")
		}
	}
}

func TestKafkaAcknowledgementModes(t *testing.T) {
	for _, mode := range []string{"all", "leader"} {
		c := driver.Config{Options: map[string]string{"acks": mode}}
		d, err := driver.New("kafka", c)
		if err != nil {
			t.Fatal(err)
		}
		k := d.(*kafka)
		cl, err := k.client(nil)
		if err != nil {
			t.Fatal(err)
		}
		want := kgo.AllISRAcks()
		if mode == "leader" {
			want = kgo.LeaderAck()
		}
		if got := cl.OptValue(kgo.RequiredAcks); got != want {
			t.Errorf("%s: %v", mode, got)
		}
		cl.Close()
		d.Close()
	}
	if _, err := driver.New("kafka", driver.Config{Options: map[string]string{"acks": "quorum"}}); err == nil {
		t.Fatal("accepted unsupported quorum acknowledgement")
	}
}

// The unbatched profile (linger=0, batch_records=1) must hand each record to the
// SDK on its own, in order, even when a backlog is already queued.
func TestBatchReaderUnbatchedSendsEachRecordAlone(t *testing.T) {
	q := make(chan int, 100)
	for i := 0; i < 100; i++ {
		q <- i
	}
	close(q)
	adapterStats.enabled.Store(true)
	defer adapterStats.enabled.Store(false)
	b0, n0 := adapterStats.batches.Load(), adapterStats.records.Load()
	r := batchReader[int]{q: q, policy: driver.Batching{MaxBytes: 1 << 20, MaxRecords: 1}, size: func(int) int { return 64 }}
	for i := 0; i < 100; i++ {
		if got := r.next(); !reflect.DeepEqual(got, []int{i}) {
			t.Fatalf("batch %d: %v", i, got)
		}
	}
	if got := r.next(); got != nil {
		t.Fatalf("after close: %v", got)
	}
	if b, n := adapterStats.batches.Load()-b0, adapterStats.records.Load()-n0; b != 100 || n != 100 {
		t.Fatalf("stats counted %d records in %d batches", n, b)
	}
	if m := adapterStats.maxRecords.Load(); m != 1 {
		t.Fatalf("max records per batch %d", m)
	}
}

func TestPulsarZeroLingerDisablesBatching(t *testing.T) {
	d := &pulsarDriver{cfg: driver.Config{Topics: []string{"t"}, Options: map[string]string{"linger": "0", "batch_records": "1"}}}
	o, err := d.producerOptions(0, "p")
	if err != nil {
		t.Fatal(err)
	}
	if !o.DisableBatching || o.BatchingMaxMessages != 1 {
		t.Fatalf("pulsar unbatched options: disable=%v max=%d", o.DisableBatching, o.BatchingMaxMessages)
	}
}

func TestKafkaHonorsRecordCap(t *testing.T) {
	d, err := driver.New("kafka", driver.Config{Options: map[string]string{"linger": "0", "batch_records": "1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	cl, err := d.(*kafka).client(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if got := cl.OptValue(kgo.ProducerBatchMaxRecords); got != 1 {
		t.Fatalf("franz-go record cap %v, want 1", got)
	}
}
