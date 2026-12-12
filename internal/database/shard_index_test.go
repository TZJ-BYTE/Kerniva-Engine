package database

import (
	"hash/fnv"
	"strconv"
	"testing"
	"unsafe"
)

func TestShardIndexMatchesUnsignedFNV(t *testing.T) {
	keys := []string{"", "a", "hello", "\x00\xff", "数据库"}
	for i := 0; i < 512; i++ {
		keys = append(keys, strconv.Itoa(i))
	}
	for _, key := range keys {
		hash := fnv.New32a()
		_, _ = hash.Write([]byte(key))
		want := int(uint64(hash.Sum32()) % ShardCount)
		if got := getShardIndex(key); got != want {
			t.Fatalf("getShardIndex(%q) = %d, want %d (hash %08x)", key, got, want, hash.Sum32())
		}
	}
}

func TestUsedMemoryCounterAlignment(t *testing.T) {
	if offset := unsafe.Offsetof(Database{}.usedMemory); offset != 0 {
		t.Fatalf("usedMemory offset = %d, want 0 to preserve 64-bit atomic alignment", offset)
	}
	db := NewDatabase(0)
	t.Cleanup(func() { _ = db.Close() })
	if err := db.SetStringBytes([]byte("a"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if used := db.GetStats()["used_memory_bytes"].(int64); used <= 0 {
		t.Fatalf("used_memory_bytes after write = %d, want positive", used)
	}
	if value, err := db.GetRangeStringBytes([]byte("a"), 0, -1); err != nil || value != "value" {
		t.Fatalf("read after write = %q, %v; want %q", value, err, "value")
	}
}
