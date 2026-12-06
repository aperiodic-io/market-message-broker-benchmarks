package drivers

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	plog "github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/sirupsen/logrus"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// pulsarDriver publishes to Apache Pulsar.
//
// Topology: one partitioned topic per channel (persistent://public/default/md.trades with
// -partitions partitions); the namespace's persistence policy writes every entry to 3 bookies
// and acks at 2 (ensemble 3, write quorum 3, ack quorum 2). Producer: one per topic and shard,
// a custom router sends a symbol to its partition, batching with a 1 ms max delay, no
// compression. Subscribers: one exclusive subscription per subscriber, from the earliest
// message, acking each message (the client groups acks).
type pulsarDriver struct {
	cfg    driver.Config
	client pulsar.Client
	admin  string
}

func init() { driver.Register("pulsar", newPulsar) }

func newPulsar(c driver.Config) (driver.Driver, error) {
	var urls []string
	for _, b := range c.Split() {
		urls = append(urls, b)
	}
	l := logrus.New()
	// Admission failures are reported through the callback and recorded by the
	// benchmark. Avoid logging every rejected record during overload, which can
	// otherwise dominate client CPU and fill disk with duplicate SDK messages.
	l.SetLevel(logrus.PanicLevel)
	cl, err := pulsar.NewClient(pulsar.ClientOptions{
		URL: "pulsar://" + strings.Join(urls, ","), OperationTimeout: 60 * time.Second,
		ConnectionTimeout: 10 * time.Second, Logger: plog.NewLoggerWithLogrus(l),
		MaxConnectionsPerBroker: 1,
	})
	if err != nil {
		return nil, err
	}
	host := strings.Split(c.Split()[0], ":")[0]
	return &pulsarDriver{cfg: c, client: cl, admin: c.Opt("admin", "http://"+host+":8080")}, nil
}

func (d *pulsarDriver) topic(t int) string { return "persistent://public/default/" + d.cfg.Topics[t] }

func (d *pulsarDriver) http(method, path, body string) (int, string, error) {
	req, _ := http.NewRequest(method, d.admin+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), nil
}

func (d *pulsarDriver) Setup(ctx context.Context) error {
	deadline := time.Now().Add(5 * time.Minute)
	for {
		code, _, err := d.http("GET", "/admin/v2/clusters", "")
		if err == nil && code == 200 {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("pulsar admin not ready: %v %d", err, code)
		}
		time.Sleep(2 * time.Second)
	}
	pers := fmt.Sprintf(`{"bookkeeperEnsemble":%d,"bookkeeperWriteQuorum":%d,"bookkeeperAckQuorum":%d,"managedLedgerMaxMarkDeleteRate":0}`,
		d.cfg.Replicas, d.cfg.Replicas, d.cfg.AckReplicas)
	if code, body, err := d.http("POST", "/admin/v2/namespaces/public/default/persistence", pers); err != nil || code/100 != 2 {
		return fmt.Errorf("persistence policy: %v %d %s", err, code, body)
	}
	for t := range d.cfg.Topics {
		path := "/admin/v2/persistent/public/default/" + d.cfg.Topics[t] + "/partitions"
		_, _, _ = d.http("DELETE", path+"?force=true", "")
		for {
			code, body, err := d.http("PUT", path, fmt.Sprint(d.cfg.Partitions))
			if err == nil && (code/100 == 2 || code == 409) {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("create %s: %v %d %s", d.cfg.Topics[t], err, code, body)
			}
			time.Sleep(2 * time.Second)
		}
	}
	// a produce to every partition
	for t := range d.cfg.Topics {
		p, err := d.producer(t, "setup")
		if err != nil {
			return err
		}
		for i := range d.cfg.Partitions {
			for {
				_, err := p.Send(ctx, &pulsar.ProducerMessage{Payload: []byte("warmup"), Properties: map[string]string{"p": fmt.Sprint(i)}})
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					return fmt.Errorf("first produce: %w", err)
				}
				time.Sleep(time.Second)
			}
		}
		p.Close()
	}
	return nil
}

func (d *pulsarDriver) producer(t int, name string) (pulsar.Producer, error) {
	opts, err := d.producerOptions(t, name)
	if err != nil {
		return nil, err
	}
	return d.client.CreateProducer(opts)
}

func (d *pulsarDriver) producerOptions(t int, name string) (pulsar.ProducerOptions, error) {
	b, err := d.cfg.Batching()
	if err != nil {
		return pulsar.ProducerOptions{}, err
	}
	return pulsar.ProducerOptions{
		Topic:                   d.topic(t),
		Name:                    d.cfg.Topics[t] + "-" + name,
		BatchingMaxPublishDelay: b.Linger,
		DisableBatching:         b.Linger == 0,
		BatchingMaxMessages:     uint(b.MaxRecords),
		BatchingMaxSize:         uint(b.MaxBytes),
		MaxPendingMessages:      1 << 16,
		// A saturated SDK memory/queue limit must fail sends rather than block
		// the open-loop pacer forever in SendAsync with a background context.
		DisableBlockIfQueueFull: true,
		CompressionType:         pulsar.NoCompression,
		SendTimeout:             60 * time.Second,
		MessageRouter: func(m *pulsar.ProducerMessage, md pulsar.TopicMetadata) int {
			p, _ := strconv.Atoi(m.Properties["p"])
			return p % int(md.NumPartitions())
		},
	}, nil
}

type pulsarProducer struct{ ps []pulsar.Producer }

func (d *pulsarDriver) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	pp := &pulsarProducer{}
	for t := range d.cfg.Topics {
		p, err := d.producer(t, fmt.Sprint("shard-", id))
		if err != nil {
			return nil, err
		}
		pp.ps = append(pp.ps, p)
	}
	return pp, nil
}

var partitionProps = func() []map[string]string {
	var out []map[string]string
	for i := range 1024 {
		out = append(out, map[string]string{"p": fmt.Sprint(i)})
	}
	return out
}()

func (p *pulsarProducer) Send(m driver.Message, done func(error)) {
	p.ps[m.Topic].SendAsync(context.Background(),
		&pulsar.ProducerMessage{Payload: m.Value, Key: string(m.Key), Properties: partitionProps[m.Partition]},
		func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) { done(err) })
}

func (p *pulsarProducer) Close() error {
	for _, pr := range p.ps {
		_ = pr.Flush()
		pr.Close()
	}
	return nil
}

func (d *pulsarDriver) Consume(ctx context.Context, id int, h driver.Handler) error {
	var topics []string
	for t := range d.cfg.Topics {
		topics = append(topics, d.topic(t))
	}
	ch := make(chan pulsar.ConsumerMessage, 8192)
	c, err := d.client.Subscribe(pulsar.ConsumerOptions{
		Topics:                      topics,
		SubscriptionName:            fmt.Sprint("sub-", id),
		Type:                        pulsar.Exclusive,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest,
		ReceiverQueueSize:           4096,
		MessageChannel:              ch,
	})
	if err != nil {
		return err
	}
	go func() {
		defer c.Close()
		for {
			select {
			case m := <-ch:
				h(m.Payload())
				_ = m.Consumer.Ack(m.Message)
			case <-ctx.Done():
				return
			}
		}
	}()
	return nil
}

func (d *pulsarDriver) Close() error { d.client.Close(); return nil }
