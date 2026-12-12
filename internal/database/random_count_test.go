package database

import (
	"math"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestRandomCountAllocationBounds(t *testing.T) {
	db, err := NewDatabaseWithConfig(0, &DatabaseConfig{MaxMemory: 4096})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.HSet("hash", "field", "value"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ZAdd("zset", []datastruct.ZSetMember{{Member: "member", Score: 1}}); err != nil {
		t.Fatal(err)
	}
	readers := map[string]func(int, bool) ([]string, error){
		"hash": func(count int, pairs bool) ([]string, error) { return db.HRandFields("hash", count, pairs) },
		"zset": func(count int, pairs bool) ([]string, error) { return db.ZRandMembers("zset", count, pairs) },
	}
	for name, read := range readers {
		t.Run(name+"/minimum", func(t *testing.T) {
			if _, err := read(math.MinInt, false); err == nil {
				t.Fatal("minimum integer accepted as random count")
			}
		})
		t.Run(name+"/byte-overflow", func(t *testing.T) {
			for _, pairs := range []bool{false, true} {
				if _, err := read(-math.MaxInt/4, pairs); err == nil {
					t.Fatal("unrepresentable result size accepted")
				}
			}
		})
		t.Run(name+"/valid-counts", func(t *testing.T) {
			if values, err := read(math.MaxInt, true); err != nil || len(values) != 2 {
				t.Fatalf("positive count = %v, %v; want one pair", values, err)
			}
			if values, err := read(-3, true); err != nil || len(values) != 6 {
				t.Fatalf("negative count = %v, %v; want three pairs", values, err)
			}
		})
	}
}
