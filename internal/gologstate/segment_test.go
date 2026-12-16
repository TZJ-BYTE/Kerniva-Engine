package gologstate

import (
	"math"
	"testing"
)

func TestSegmentRange(t *testing.T) {
	for _, test := range []struct {
		name        string
		first, last uint64
	}{
		{"log-00000000000000000001-00000000000000000001.seg", 1, 1},
		{"log-00000000000000000009-00000000000000000013.seg", 9, 13},
		{"log-18446744073709551615-18446744073709551615.seg", math.MaxUint64, math.MaxUint64},
	} {
		if first, last, ok := SegmentRange(test.name); !ok || first != test.first || last != test.last {
			t.Errorf("%q: got %d..%d, valid = %v", test.name, first, last, ok)
		}
	}
	for _, name := range []string{
		"", "active.log", "log-1-2.seg",
		"00000000000000000001-00000000000000000002.seg",
		"log-00000000000000000001-00000000000000000002.seg.tmp",
		"log-00000000000000000001_00000000000000000002.seg",
		"log-00000000000000000000-00000000000000000001.seg",
		"log-00000000000000000002-00000000000000000001.seg",
		"log-00000000000000000001-18446744073709551616.seg",
		"log-+0000000000000000001-00000000000000000002.seg",
		"log-0000000000000000000x-00000000000000000002.seg",
	} {
		if _, _, ok := SegmentRange(name); ok {
			t.Errorf("accepted invalid name %q", name)
		}
	}
}
