//go:build linux

package bench

import (
	"log"
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

// pacerThread pins the calling goroutine to its own OS thread with the smallest timer slack,
// so preciseSleep wakes within tens of microseconds. Go's own timers wake up to ~1 ms late on
// Linux, and spinning instead starves the network poller (the clients' acks and reads) for
// up to 10 ms at a time.
//
// The thread also runs at nice -20 (which needs CAP_SYS_NICE: scripts/run.sh grants it) so that
// when it wakes the kernel runs it at once instead of after the time slices of the client
// threads it shares the core with. (Real-time scheduling is worse: on one core the runtime's
// own spinning at real-time priority starves everything else.)
func pacerThread() {
	runtime.LockOSThread()
	_ = unix.Prctl(unix.PR_SET_TIMERSLACK, 1, 0, 0, 0)
	if err := unix.Setpriority(unix.PRIO_PROCESS, unix.Gettid(), -20); err != nil {
		log.Printf("pacer: cannot raise priority (%v): expect a higher harness floor", err)
	}
}

// preciseSleep blocks the thread for ns nanoseconds. It is a raw system call: the goroutine
// keeps its scheduler slot (P) while it sleeps, so it does not queue for one when it wakes (the
// clients run on the other Ps). It sleeps at most 1 ms at a time so that a garbage collector's
// stop-the-world never waits long for it.
func preciseSleep(ns int64) {
	for ns > 0 {
		d := min(ns, 1_000_000)
		ts := unix.NsecToTimespec(d)
		unix.RawSyscall(unix.SYS_NANOSLEEP, uintptr(unsafe.Pointer(&ts)), 0, 0)
		ns -= d
	}
}

// backgroundThread pins the calling goroutine (the generator, which runs seconds ahead) to its
// own OS thread at nice 19: it uses only the CPU nothing else on the client's core wants.
func backgroundThread() {
	runtime.LockOSThread()
	_ = unix.Setpriority(unix.PRIO_PROCESS, unix.Gettid(), 19)
}

// adviseSequential tells the kernel f is read once, front to back (larger read-ahead).
func adviseSequential(f *os.File) { _ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_SEQUENTIAL) }

// dropCached drops f's pages before offset upto (all of them for 0) from the page cache.
func dropCached(f *os.File, upto int64) { _ = unix.Fadvise(int(f.Fd()), 0, upto, unix.FADV_DONTNEED) }
