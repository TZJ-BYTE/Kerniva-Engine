package latencyclock

import (
	"syscall"
	"time"
	"unsafe"
)

var (
	kernel32         = syscall.NewLazyDLL("kernel32.dll")
	queryCounter     = kernel32.NewProc("QueryPerformanceCounter")
	queryFrequency   = kernel32.NewProc("QueryPerformanceFrequency")
	counterFrequency = readFrequency()
)

func readFrequency() int64 {
	var frequency int64
	if ok, _, _ := queryFrequency.Call(uintptr(unsafe.Pointer(&frequency))); ok == 0 || frequency <= 0 {
		panic("QueryPerformanceFrequency failed")
	}
	return frequency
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
	return time.Duration(ticks/counterFrequency)*time.Second + time.Duration(ticks%counterFrequency)*time.Second/time.Duration(counterFrequency)
}
