package database

import (
	"math"
	"slices"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestStreamRangeMatchesIDOrder(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	ids := []string{"0-0", "2-1", "2-10", "10-0", "10-1", "18446744073709551615-18446744073709551615"}
	for _, order := range [][]int{{1, 2, 3, 4, 5}, {4, -1, 2, 3, 2, 1}} {
		stream := &datastruct.Stream{LastMS: math.MaxUint64, LastSeq: math.MaxUint64}
		for _, index := range order {
			id := "legacy"
			if index >= 0 {
				id = ids[index]
			}
			stream.Entries = append(stream.Entries, datastruct.StreamEntry{ID: id, Fields: []string{"f", id}})
		}
		if err := db.Set("s", &datastruct.DataValue{Value: stream}); err != nil {
			t.Fatal(err)
		}
		for lo := range ids {
			for hi := range ids {
				for _, limit := range []int{0, 1, 3} {
					var all []string
					for _, index := range order {
						if lo <= index && index <= hi {
							all = append(all, ids[index])
						}
					}
					for _, reverse := range []bool{false, true} {
						a, b := ids[lo], ids[hi]
						if reverse {
							a, b = b, a
							slices.Reverse(all)
						}
						want := all
						if limit > 0 && limit < len(want) {
							want = want[:limit]
						}
						values, err := db.XRange("s", a, b, limit, reverse)
						if err != nil || len(values) != len(want) {
							t.Fatalf("range %q %q reverse=%t count=%d: %v, %v; want %v", a, b, reverse, limit, values, err, want)
						}
						for i, entry := range values {
							if entry.ID != want[i] || !slices.Equal(entry.Fields, []string{"f", want[i]}) {
								t.Fatalf("entry %v, want %s", entry, want[i])
							}
							entry.Fields[1] = "changed"
						}
					}
				}
			}
			result, err := db.XRead([]string{"s"}, []string{ids[lo]}, 0)
			if err != nil {
				t.Fatal(err)
			}
			var want, got []string
			for _, i := range order {
				if i > lo {
					want = append(want, ids[i])
				}
			}
			for _, r := range result {
				for _, entry := range r.Entries {
					got = append(got, entry.ID)
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("after %s = %v, want %v", ids[lo], got, want)
			}
		}
	}
}

func TestStreamRangeWithStaleLastID(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	stream := &datastruct.Stream{LastMS: 1, Entries: []datastruct.StreamEntry{{ID: "10-0"}}}
	if err := db.Set("s", &datastruct.DataValue{Value: stream}); err != nil {
		t.Fatal(err)
	}
	if first, err := db.XRange("s", "-", "+", 0, false); err != nil || len(first) != 1 {
		t.Fatalf("before append: %v %v", first, err)
	}
	if _, err := db.XAdd("s", "2-0", []string{"f", "v"}, -1, false); err != nil {
		t.Fatal(err)
	}
	if got, err := db.XRange("s", "2-0", "2-0", 0, false); err != nil || len(got) != 1 || got[0].ID != "2-0" {
		t.Fatalf("after append: %v %v", got, err)
	}
}
