package database

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestStreamGroupMutationAccountingAndRollback(t *testing.T) {
	db, _ := persistentTestDB(t, 4096)
	const key, group = "stream-accounting", "group"
	version := db.WatchKeyVersion(key)
	if err := db.XGroupCreate(key, group, "0-0", true); err != nil {
		t.Fatal(err)
	}
	sh := db.getShard(key)
	sh.lock.RLock()
	wantMemory := int64(len(key)) + sh.data[key].ApproximateSize()
	sh.lock.RUnlock()
	if db.usedMemory != wantMemory || db.KeyVersion(key) != version+1 {
		t.Fatalf("MKSTREAM accounting: memory=%d WATCH=%d; want %d and %d", db.usedMemory, db.KeyVersion(key), wantMemory, version+1)
	}
	if id, err := db.XAdd(key, "1-0", []string{"field", "value"}, -1, false); id != "1-0" || err != nil {
		t.Fatalf("XADD = %q, %v", id, err)
	}
	expiry := time.Now().Add(time.Hour).UnixMilli()
	if ok, err := db.PExpireAt(key, expiry); !ok || err != nil {
		t.Fatalf("PEXPIREAT = %v, %v", ok, err)
	}
	version, memory, sequence := db.KeyVersion(key), db.usedMemory, db.goLog.Stats().LastSequence
	if _, err := db.XReadGroup(group, strings.Repeat("x", 8192), key, ">", 1, false); err == nil || !strings.Contains(err.Error(), "OOM") {
		t.Fatalf("over-budget XREADGROUP = %v", err)
	}
	if got := db.goLog.Stats().LastSequence; got != sequence {
		t.Fatalf("over-budget XREADGROUP wrote WAL: sequence = %d, want %d", got, sequence)
	}
	checkStreamGroupRollback := func() {
		t.Helper()
		if db.usedMemory != memory || db.KeyVersion(key) != version {
			t.Fatalf("rollback memory=%d WATCH=%d; want %d and %d", db.usedMemory, db.KeyVersion(key), memory, version)
		}
		if got, ok := db.GetExpireTime(key); got != expiry || !ok {
			t.Fatalf("rollback expiry = %d, %v; want %d", got, ok, expiry)
		}
		sh.lock.RLock()
		defer sh.lock.RUnlock()
		g := sh.data[key].Value.(*datastruct.Stream).FindGroup(group)
		if g == nil || g.LastDeliveredID != "0-0" || len(g.Consumers) != 0 || len(g.Pel) != 0 {
			t.Fatalf("rollback left group changes: %+v", g)
		}
	}
	checkStreamGroupRollback()
	if err := db.goLog.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.XReadGroup(group, "consumer", key, ">", math.MaxInt, false); err == nil {
		t.Fatalf("XREADGROUP with closed WAL accepted COUNT %d", math.MaxInt)
	}
	checkStreamGroupRollback()
}
