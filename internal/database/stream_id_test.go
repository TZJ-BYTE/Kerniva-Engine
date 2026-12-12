package database

import (
	"slices"
	"testing"
)

func TestXAddStreamIDSequenceExhaustion(t *testing.T) {
	const max = "18446744073709551615"
	const previousMS = "18446744073709551614"
	for _, tc := range []struct {
		name, previous, request, want string
	}{
		{"auto-carry", previousMS + "-" + max, "*", max + "-0"},
		{"auto-increment", max + "-0", "*", max + "-1"},
		{"auto-exhausted", max + "-" + max, "*", ""},
		{"fixed-exhausted", previousMS + "-" + max, previousMS + "-*", ""},
		{"fixed-next-ms", previousMS + "-" + max, max + "-*", max + "-0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := NewDatabase(0)
			defer db.Close()
			const key = "stream"
			fields := []string{"field", "value"}
			if got, err := db.XAdd(key, tc.previous, fields, -1, false); got != tc.previous || err != nil {
				t.Fatalf("seed XADD = %q, %v; want %q", got, err, tc.previous)
			}

			version, memory := db.WatchKeyVersion(key), db.usedMemory
			got, err := db.XAdd(key, tc.request, fields, -1, false)
			wantEntries := []string{tc.previous}
			if tc.want == "" {
				if got != "" || err == nil {
					t.Errorf("XADD %q = %q, %v; want error", tc.request, got, err)
				}
				if db.usedMemory != memory {
					t.Errorf("failed XADD used %d bytes; want %d", db.usedMemory, memory)
				}
			} else {
				if got != tc.want || err != nil {
					t.Errorf("XADD %q = %q, %v; want %q", tc.request, got, err, tc.want)
				}
				wantEntries = append(wantEntries, tc.want)
				version++
			}
			if got := db.KeyVersion(key); got != version {
				t.Errorf("WATCH version = %d; want %d", got, version)
			}
			entries, err := db.XRange(key, "-", "+", 0, false)
			ids := make([]string, 0, len(entries))
			for _, entry := range entries {
				ids = append(ids, entry.ID)
			}
			if err != nil || !slices.Equal(ids, wantEntries) {
				t.Errorf("XRANGE = %v, %v; want %v", ids, err, wantEntries)
			}
		})
	}
}
