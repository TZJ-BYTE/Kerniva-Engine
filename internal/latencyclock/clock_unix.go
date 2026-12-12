//go:build !windows

package latencyclock

import "time"

var clockOrigin = time.Now()

// Now returns an opaque reading for use with Since.
func Now() int64 { return time.Since(clockOrigin).Nanoseconds() }

// Since returns the elapsed monotonic time since start.
func Since(start int64) time.Duration { return time.Duration(Now() - start) }
