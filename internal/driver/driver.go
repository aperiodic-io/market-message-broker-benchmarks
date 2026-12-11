// Package driver is the interface every broker implements for the benchmark, and the registry
// of implementations.
package driver

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// Config is what the runner tells a driver.
type Config struct {
	// Brokers is the comma-separated list of addresses the driver connects to.
	Brokers string
	// Topics are the channel topics ("md.trades", "md.quotes", "md.l2").
	Topics []string
	// Partitions per topic. Messages of a symbol always go to the same partition
	// (symbol index % Partitions), which keeps each symbol's messages in order.
	Partitions int
	// Consumers is the number of independent subscribers (Consume ids 0..Consumers-1).
	Consumers int
	// LateConsumer is the 1-based id of the subscriber that starts after the run has begun
	// (0: none). A driver whose live feed starts from now reads that one from a position.
	LateConsumer int
	// Replicas is the replication factor (3) and AckReplicas the copies a publish waits for (2).
	Replicas, AckReplicas int
	// Options are driver-specific key=value settings (-opt).
	Options map[string]string
}

// Opt returns option k or def.
func (c Config) Opt(k, def string) string {
	if v, ok := c.Options[k]; ok {
		return v
	}
	return def
}

// Message is one publish.
type Message struct {
	Topic     int // index into Config.Topics
	Partition int
	Key       []byte // the symbol
	Value     []byte
	// DedupID, when set, identifies the message across publishers: a system with built-in
	// deduplication keeps one copy of the messages that carry the same id (the duplicated feed
	// handler scenario). Drivers without deduplication ignore it.
	DedupID []byte
}

// Producer publishes asynchronously. Send must not block for long: it hands the message to the
// client library, which batches. done is called once with the outcome when the broker
// acknowledges (nil error) or gives up; it may be called from any goroutine.
// A Producer is used by one goroutine.
type Producer interface {
	Send(m Message, done func(error))

	Close() error
}

// Handler receives every consumed message value. Drivers may call it concurrently;
// implementations must synchronize shared state.
type Handler func(value []byte)

// Driver is one broker.
type Driver interface {
	// Setup creates the topics (fresh) and waits until they accept writes.
	Setup(ctx context.Context) error
	NewProducer(ctx context.Context, id int) (Producer, error)
	// Consume reads every partition of every topic from the start until ctx is done.
	// It returns once the subscription is established; delivery continues in the background.
	Consume(ctx context.Context, id int, h Handler) error
	Close() error
}

type factory func(Config) (Driver, error)

var registry = map[string]factory{}

// Register adds a driver.
func Register(name string, f factory) { registry[name] = f }

// New makes the named driver.
func New(name string, c Config) (Driver, error) {
	f, ok := registry[name]
	if !ok {
		return nil, fmt.Errorf("unknown driver %q (have %s)", name, strings.Join(Names(), ", "))
	}
	c, err := c.Normalize()
	if err != nil {
		return nil, err
	}
	return f(c)
}

// Names lists the drivers.
func Names() []string {
	var n []string
	for k := range registry {
		n = append(n, k)
	}
	sort.Strings(n)
	return n
}

// Split splits the broker list.
func (c Config) Split() []string { return strings.Split(c.Brokers, ",") }
