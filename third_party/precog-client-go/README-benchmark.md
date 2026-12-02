# precog-client/go, vendored

The Go client of Precog from aperiodic-io/precog `clients/go` at commit 12f8a48 (main, 2 Dec
2026), Apache-2.0, with one addition: `Producer.Reap`, `Producer.Oldest` and `Producer.Reaped`,
which report each batch's acknowledgement as soon as it arrives instead of only when Flush needs
its slot or Sync waits for all (see reap_test.go; proposed upstream in aperiodic-io/precog#501). The benchmark's Precog driver uses them so
that a saturated sender learns of acks without blocking on Sync. The integration tests skip without a running node.
