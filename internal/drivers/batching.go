package drivers

import (
	"time"

	"github.com/aperiodic-io/market-message-broker-benchmarks/internal/driver"
)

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
	// Match the fixed safety ceiling in Fibre's SDK. Kafka has no record-count
	// setting; its encoded-byte ceiling is the corresponding native limit.
	for bytes < r.policy.MaxBytes && len(batch) < driver.MaxBatchRecords {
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
