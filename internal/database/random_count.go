package database

import (
	"errors"
	"math"
	"math/rand/v2"
	"unsafe"
)

// A positive count selects distinct items. A negative count samples with
// replacement, so the result can be larger than the source collection.
func sampleStrings(n, count int, pairs bool, add func([]string, int) []string) ([]string, error) {
	if n == 0 || count == 0 {
		return []string{}, nil
	}
	width := 1
	if pairs {
		width = 2
	}
	replace := count < 0
	if replace {
		// Check the byte size before negating count (including MinInt).
		if count < -math.MaxInt/(width*int(unsafe.Sizeof(""))) {
			return nil, errors.New("ERR value is not an integer or out of range")
		}
		count = -count
	} else {
		count = min(count, n)
	}
	out := make([]string, 0, count*width)
	if replace || count == 1 {
		for range count {
			out = add(out, rand.IntN(n))
		}
	} else {
		for _, i := range rand.Perm(n)[:count] {
			out = add(out, i)
		}
	}
	return out, nil
}
