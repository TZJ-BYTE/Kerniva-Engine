package database

import (
	"encoding/gob"
	"testing"
	"testing/synctest"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

// Capturing this LRU victim for rollback advances the virtual clock inside
// checkMemoryLimit, after HSET looked up the hash but before it writes.
type slowHashVictim struct{}

func (slowHashVictim) GobEncode() ([]byte, error) {
	time.Sleep(2 * time.Millisecond)
	return nil, nil
}

func (*slowHashVictim) GobDecode([]byte) error { return nil }

func TestHashExpiryDuringEviction(t *testing.T) {
	gob.Register(slowHashVictim{})
	const key = "hash"
	victim := samePersistentShard(key)
	for _, tc := range []struct {
		name    string
		ttl     int64
		expired bool
	}{
		{"past", 1, true},
		{"at-deadline", 2, false},
		{"before", 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db := NewDatabase(0)
				defer db.Close()
				db.evictionPolicy = "allkeys-lru"
				if err := db.Set(victim, &datastruct.DataValue{Value: slowHashVictim{}}); err != nil {
					t.Fatal(err)
				}
				deadline := time.Now().UnixMilli() + tc.ttl
				if err := db.Set(key, &datastruct.DataValue{
					Value:      &datastruct.Hash{Data: map[string]string{"f": "old", "g": "keep"}},
					ExpireTime: deadline,
				}); err != nil {
					t.Fatal(err)
				}
				version, victimVersion := watchKeyForTest(t, db, key), watchKeyForTest(t, db, victim)
				db.maxMemory = db.usedMemory - 1
				added, err := db.HSetMany(key, []string{"f", "f"}, []string{"temp", "new"})
				if err != nil || db.Exists(victim) {
					t.Fatalf("HSET err=%v, victim present=%v", err, db.Exists(victim))
				}
				if got, ok, err := db.HGet(key, "f"); err != nil || !ok || got != "new" {
					t.Fatalf("last write = %q, %v, %v", got, ok, err)
				}
				wantAdded, wantExpiry, wantG := int64(0), deadline, "keep"
				wantMemory := int64(len(key) + 24 + len("fnew") + len("gkeep") + 2*datastruct.HashFieldOverhead)
				if tc.expired {
					wantAdded, wantExpiry, wantG = 1, 0, ""
					wantMemory -= int64(len("gkeep") + datastruct.HashFieldOverhead)
				}
				g, kept, err := db.HGet(key, "g")
				expiry, ok := db.GetExpireTime(key)
				if added != wantAdded || err != nil || kept == tc.expired || g != wantG || !ok || expiry != wantExpiry {
					t.Fatalf("added=%d, g=%q (%v, %v), expiry=%d (%v), want %d, %q, %d", added, g, kept, err, expiry, ok, wantAdded, wantG, wantExpiry)
				}
				if db.usedMemory != wantMemory || db.KeyVersion(key) != version+1 || db.KeyVersion(victim) != victimVersion+1 {
					t.Fatalf("memory=%d (want %d), key and victim versions=%d, %d", db.usedMemory, wantMemory, db.KeyVersion(key), db.KeyVersion(victim))
				}
			})
		})
	}
}
