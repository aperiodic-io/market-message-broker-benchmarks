//go:build solace

package drivers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"solace.dev/go/messaging"
	"solace.dev/go/messaging/pkg/solace"
	"solace.dev/go/messaging/pkg/solace/config"
	"solace.dev/go/messaging/pkg/solace/message"
	"solace.dev/go/messaging/pkg/solace/resource"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// solaceDriver publishes to Solace PubSub+ (Standard edition) with its Go API.
//
// Solace's API is CGo (it wraps the C library), so this driver is built only with the `solace`
// tag, into its own binary (scripts/build.sh): every other system keeps the static binary.
//
// Topology: an HA group of three brokers (primary, backup and a monitor that holds no data).
// Guaranteed messages are acknowledged once the active broker has spooled them and its mate has
// a copy: 2 copies, as the other systems. A message goes to topic
// md/<channel>/<partition>/<SYMBOL> (Solace topics are hierarchical, so one channel is the
// md/<channel>/> part of the tree), published as a persistent message with a publish receipt.
// Each subscriber has its own durable exclusive queue subscribed to md/> (Solace's way to give a
// consumer a persistent, ordered copy of a topic tree), consumed with auto-acknowledgement.
//
// The free Standard edition caps ingress at 10,000 messages a second: above that the broker
// throttles publishers, whose buffer (4096 messages) then pushes back on the benchmark.
type solaceDriver struct {
	cfg   driver.Config
	hosts string
	semp  []string
}

func init() { driver.Register("solace", newSolace) }

func newSolace(c driver.Config) (driver.Driver, error) {
	var hosts, semp []string
	for _, b := range c.Split() {
		host := strings.Split(b, ":")[0]
		hosts = append(hosts, "tcp://"+b)
		semp = append(semp, "http://"+host+":8080")
	}
	return &solaceDriver{cfg: c, hosts: strings.Join(hosts, ","), semp: semp}, nil
}

func (d *solaceDriver) topic(t, p int, key string) string {
	ch := strings.TrimPrefix(d.cfg.Topics[t], "md.")
	return "md/" + ch + "/" + strconv.Itoa(p) + "/" + key
}

// sempCall sends a SEMP v2 config request to whichever broker is active.
func (d *solaceDriver) sempCall(method, path string, body any) (int, string, error) {
	var last error
	for _, base := range d.semp {
		var rd io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rd = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, base+"/SEMP/v2/config"+path, rd)
		req.SetBasicAuth("admin", "admin")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			last = err
			continue
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		// the standby refuses config changes: try the next broker
		if resp.StatusCode/100 != 2 && strings.Contains(string(b), "NOT_ALLOWED") {
			last = fmt.Errorf("%s: %s", base, b)
			continue
		}
		return resp.StatusCode, string(b), nil
	}
	return 0, "", last
}

func (d *solaceDriver) queue(id int) string { return "q-sub-" + strconv.Itoa(id) }

func (d *solaceDriver) Setup(ctx context.Context) error {
	deadline := time.Now().Add(5 * time.Minute)
	for {
		code, _, err := d.sempCall("GET", "/msgVpns/default", nil)
		if err == nil && code == 200 {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("solace SEMP not ready: %v %d", err, code)
		}
		time.Sleep(2 * time.Second)
	}
	spool, _ := strconv.Atoi(d.cfg.Opt("spool_mb", "6000"))
	if code, body, err := d.sempCall("PATCH", "/msgVpns/default", map[string]any{"maxMsgSpoolUsage": spool}); err != nil || code/100 != 2 {
		return fmt.Errorf("vpn spool: %v %d %s", err, code, body)
	}
	for id := range d.cfg.Consumers {
		q := d.queue(id)
		_, _, _ = d.sempCall("DELETE", "/msgVpns/default/queues/"+q, nil)
		code, body, err := d.sempCall("POST", "/msgVpns/default/queues", map[string]any{
			"queueName": q, "accessType": "exclusive", "permission": "consume",
			"ingressEnabled": true, "egressEnabled": true, "maxMsgSpoolUsage": spool,
		})
		if err != nil || code/100 != 2 {
			return fmt.Errorf("queue %s: %v %d %s", q, err, code, body)
		}
		code, body, err = d.sempCall("POST", "/msgVpns/default/queues/"+q+"/subscriptions", map[string]any{"subscriptionTopic": "md/>"})
		if err != nil || code/100 != 2 {
			return fmt.Errorf("subscription %s: %v %d %s", q, err, code, body)
		}
	}
	return nil
}

func (d *solaceDriver) service() (solace.MessagingService, error) {
	svc, err := messaging.NewMessagingServiceBuilder().FromConfigurationProvider(config.ServicePropertyMap{
		config.TransportLayerPropertyHost:                 d.hosts,
		config.ServicePropertyVPNName:                     "default",
		config.AuthenticationPropertySchemeBasicUserName:  "default",
		config.AuthenticationPropertySchemeBasicPassword:  "",
		config.TransportLayerPropertyReconnectionAttempts: -1,
	}).Build()
	if err != nil {
		return nil, err
	}
	for range 60 {
		if err = svc.Connect(); err == nil {
			return svc, nil
		}
		time.Sleep(2 * time.Second)
	}
	return nil, err
}

type solaceProducer struct {
	d   *solaceDriver
	svc solace.MessagingService
	pub solace.PersistentMessagePublisher
}

func (d *solaceDriver) NewProducer(ctx context.Context, id int) (driver.Producer, error) {
	svc, err := d.service()
	if err != nil {
		return nil, err
	}
	pub, err := svc.CreatePersistentMessagePublisherBuilder().OnBackPressureWait(4096).Build()
	if err != nil {
		return nil, err
	}
	if err := pub.Start(); err != nil {
		return nil, err
	}
	pub.SetMessagePublishReceiptListener(func(r solace.PublishReceipt) {
		if done, ok := r.GetUserContext().(func(error)); ok {
			done(r.GetError())
		}
	})
	return &solaceProducer{d: d, svc: svc, pub: pub}, nil
}

func (p *solaceProducer) Send(m driver.Message, done func(error)) {
	msg, err := p.svc.MessageBuilder().BuildWithByteArrayPayload(m.Value)
	if err == nil {
		err = p.pub.Publish(msg, resource.TopicOf(p.d.topic(m.Topic, m.Partition, string(m.Key))), nil, done)
		// the C library copied it; free its C memory now (finalizers alone are too late here:
		// the harness runs the garbage collector rarely)
		msg.Dispose()
	}
	if err != nil {
		done(err)
	}
}

func (p *solaceProducer) Flush() {}

func (p *solaceProducer) Close() error {
	_ = p.pub.Terminate(30 * time.Second)
	return p.svc.Disconnect()
}

func (d *solaceDriver) Consume(ctx context.Context, id int, h driver.Handler) error {
	svc, err := d.service()
	if err != nil {
		return err
	}
	rcv, err := svc.CreatePersistentMessageReceiverBuilder().WithMessageAutoAcknowledgement().
		Build(resource.QueueDurableExclusive(d.queue(id)))
	if err != nil {
		return err
	}
	if err := rcv.Start(); err != nil {
		return err
	}
	var mu sync.Mutex
	errs := 0
	if err := rcv.ReceiveAsync(func(m message.InboundMessage) {
		b, ok := m.GetPayloadAsBytes()
		if !ok {
			if errs++; errs <= 3 {
				log.Printf("solace: message without a byte payload")
			}
			m.Dispose()
			return
		}
		mu.Lock()
		h(b)
		mu.Unlock()
		m.Dispose()
	}); err != nil {
		return err
	}
	go func() {
		<-ctx.Done()
		_ = rcv.Terminate(5 * time.Second)
		_ = svc.Disconnect()
	}()
	return nil
}

func (d *solaceDriver) Close() error { return nil }
