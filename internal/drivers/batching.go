package drivers

import (
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

// adapterBatchStats counts the batches the adapter collectors hand to their SDKs
// (-opt batch_stats=true), so a run can show how many records each send carried.
// The counters are off unless requested, keeping atomics out of the hot path.
type adapterBatchStats struct {
	enabled          atomic.Bool
	batches, records atomic.Int64
	maxRecords       atomic.Int64
	once             sync.Once
}

var adapterStats = &adapterBatchStats{}

// enableBatchStats starts the periodic log when the run asked for batch statistics.
func enableBatchStats(c driver.Config) {
	if c.Opt("batch_stats", "") != "true" {
		return
	}
	adapterStats.enabled.Store(true)
	adapterStats.once.Do(func() { go adapterStats.report() })
}

func (s *adapterBatchStats) add(n int) {
	s.batches.Add(1)
	s.records.Add(int64(n))
	for {
		m := s.maxRecords.Load()
		if int64(n) <= m || s.maxRecords.CompareAndSwap(m, int64(n)) {
			return
		}
	}
}

func (s *adapterBatchStats) report() {
	var b0, n0 int64
	for range time.Tick(10 * time.Second) {
		b, n := s.batches.Load(), s.records.Load()
		if db, dn := b-b0, n-n0; db > 0 {
			log.Printf("adapter batches (last 10 s): %d records/s, %d batches/s, %.2f records per batch; total %d records in %d batches, max %d records per batch",
				dn/10, db/10, float64(dn)/float64(db), n, b, s.maxRecords.Load())
		}
		b0, n0 = b, n
	}
}

// batchReader collects from the first record until the window expires or adding
// another record would exceed the byte target. It keeps that next record for the
// following batch, preserving order. A record above the target is sent alone.
// Zero linger drains only records already queued. Close drains the final batch.
type batchReader[T any] struct {
	q       <-chan T
	policy  driver.Batching
	size    func(T) int
	pending *T
}

func (r *batchReader[T]) next() []T {
	batch := r.collect()
	if len(batch) > 0 && adapterStats.enabled.Load() {
		adapterStats.add(len(batch))
	}
	return batch
}

func (r *batchReader[T]) collect() []T {
	var first T
	if r.pending != nil {
		first = *r.pending
		r.pending = nil
	} else {
		var ok bool
		first, ok = <-r.q
		if !ok {
			return nil
		}
	}
	batch := []T{first}
	bytes := r.size(first)
	var timer *time.Timer
	var deadline <-chan time.Time
	if r.policy.Linger > 0 {
		timer = time.NewTimer(r.policy.Linger)
		defer timer.Stop()
		deadline = timer.C
	}
	maxRecords := r.policy.MaxRecords
	if maxRecords == 0 {
		maxRecords = driver.MaxBatchRecords
	}
	for bytes < r.policy.MaxBytes && len(batch) < maxRecords {
		var m T
		var ok bool
		if deadline == nil {
			select {
			case m, ok = <-r.q:
			default:
				return batch
			}
		} else {
			// Check expiry first: a permanently ready queue must not extend linger.
			select {
			case <-deadline:
				return batch
			default:
			}
			select {
			case m, ok = <-r.q:
			case <-deadline:
				return batch
			}
		}
		if !ok {
			return batch
		}
		n := r.size(m)
		if bytes+n > r.policy.MaxBytes {
			r.pending = &m
			return batch
		}
		batch = append(batch, m)
		bytes += n
	}
	return batch
}
