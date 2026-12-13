package latencyclock

import (
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	kernel32         = syscall.NewLazyDLL("kernel32.dll")
	queryCounter     = kernel32.NewProc("QueryPerformanceCounter")
	queryFrequency   = kernel32.NewProc("QueryPerformanceFrequency")
	counterFrequency = sync.OnceValue(readFrequency)
)

func readFrequency() int64 {
	var frequency int64
	if ok, _, _ := queryFrequency.Call(uintptr(unsafe.Pointer(&frequency))); ok == 0 || frequency <= 0 {
		panic("QueryPerformanceFrequency failed")
	}
	return frequency
}

// Origin pairs a Unix nanosecond timestamp with its monotonic reading for Since.
// Take the narrowest bracket to limit skew from lazy imports and preemption.
func Origin() (unixNS, start int64) {
	counterFrequency()
	var wall windows.Filetime
	var best int64
	for i := range 5 {
		before := Now()
		windows.GetSystemTimePreciseAsFileTime(&wall)
		span := Now() - before
		if i == 0 || span < best {
			best, unixNS, start = span, wall.Nanoseconds(), before+span/2
		}
	}
	return unixNS, start
}

// Now returns an opaque reading for use with Since.
func Now() int64 {
	var counter int64
	if ok, _, _ := queryCounter.Call(uintptr(unsafe.Pointer(&counter))); ok == 0 {
		panic("QueryPerformanceCounter failed")
	}
	return counter
}

// Since returns the elapsed monotonic time since start.
func Since(start int64) time.Duration {
	ticks := Now() - start
	freq := counterFrequency()
	return time.Duration(ticks/freq)*time.Second + time.Duration(ticks%freq)*time.Second/time.Duration(freq)
}
