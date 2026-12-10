package bench

import (
	"time"
	_ "unsafe" // go:linkname
)

// The harness reads the clock several times per message (send stamp, ack, every subscriber's
// receive). time.Now reads two clocks (wall and monotonic: ~75 ns on this KVM host's kvm-clock);
// the monotonic clock alone is one vDSO read (~41 ns). Every stamp and its reading happen in this
// one process, so latencies need only one clock that never steps: the monotonic clock, offset so
// its values still read as unix nanoseconds (a driver may store a stamp as a timestamp column).
// A wall-clock step or slew (NTP) during a run therefore cannot distort a latency.

//go:linkname nanotime runtime.nanotime
func nanotime() int64

var monoToUnix = time.Now().UnixNano() - nanotime()

// nowNs is the current time in unix nanoseconds, read from the monotonic clock.
func nowNs() int64 { return monoToUnix + nanotime() }

// unixTime converts a nowNs reading to a time.Time.
func unixTime(ns int64) time.Time { return time.Unix(0, ns) }
