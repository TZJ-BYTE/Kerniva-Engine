package database

import (
	"strings"
	"testing"
	"time"
)

func TestXAddResidentBudgetAndFallback(t *testing.T) {
	db := newResidentDatabase(0, &DatabaseConfig{Type: MemoryOnly, MaxMemoryPolicy: "noeviction"})
	defer db.Close()

	const key = "stream"
	fields := []string{"", "\x00\xff"}
	add := func(id string, maxLen int) {
		t.Helper()
		if got, err := db.XAdd(key, id, fields, maxLen, false); err != nil || got != id {
			t.Fatalf("XADD %s = %q, %v", id, got, err)
		}
	}
	assertState := func(wantVersion uint64, first, last string) {
		t.Helper()
		if got := db.KeyVersion(key); got != wantVersion {
			t.Fatalf("WATCH version = %d, want %d", got, wantVersion)
		}
		entries, err := db.XRange(key, "-", "+", 0, false)
		if err != nil || len(entries) != 2 || entries[0].ID != first || entries[1].ID != last || entries[0].Fields[1] != "\x00\xff" || entries[1].Fields[1] != "\x00\xff" {
			t.Fatalf("XRANGE = %+v, %v", entries, err)
		}
		if db.usedMemory != db.maxMemory {
			t.Fatalf("used memory = %d, want %d", db.usedMemory, db.maxMemory)
		}
	}

	add("1-0", -1)
	version := db.WatchKeyVersion(key)
	const entrySize = 3 + 32 + 48 + 2*(16+8) + 2
	db.maxMemory = db.usedMemory + entrySize
	add("2-0", 2)
	fields[1] = "changed"
	assertState(version+1, "1-0", "2-0")
	fields[1] = "\x00\xff"
	if _, err := db.XAdd(key, "3-0", fields, -1, false); err == nil || !strings.HasPrefix(err.Error(), "OOM") {
		t.Fatalf("untrimmed XADD over budget: %v", err)
	}
	assertState(version+1, "1-0", "2-0")

	deadline := time.Now().Add(time.Hour).UnixMilli()
	if ok, err := db.PExpireAt(key, deadline); !ok || err != nil {
		t.Fatalf("PEXPIREAT = %v, %v", ok, err)
	}
	version = db.KeyVersion(key)
	add("3-0", 2)
	assertState(version+1, "2-0", "3-0")
	if got, ok := db.GetExpireTime(key); !ok || got != deadline {
		t.Fatalf("stream expiry = %d, %v, want %d", got, ok, deadline)
	}
}

func TestXAddPersistentRollback(t *testing.T) {
	db, _ := persistentTestDB(t, 4096)
	const key = "stream"
	fields := []string{"field", "value"}
	if _, err := db.XAdd(key, "1-0", fields, -1, false); err != nil {
		t.Fatal(err)
	}
	version, memory := db.WatchKeyVersion(key), db.usedMemory
	if err := db.goLog.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.XAdd(key, "2-0", fields, -1, false); err == nil {
		t.Fatal("XADD accepted with a closed WAL")
	}
	entries, err := db.XRange(key, "-", "+", 0, false)
	if err != nil || len(entries) != 1 || entries[0].ID != "1-0" {
		t.Fatalf("XRANGE after failed XADD = %+v, %v", entries, err)
	}
	if db.usedMemory != memory || db.KeyVersion(key) != version {
		t.Fatal("failed XADD changed memory or WATCH version")
	}
}
