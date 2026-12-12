package database

import (
	"testing"
	"time"
)

func TestBatchWriteDuplicateOwnershipAndWatch(t *testing.T) {
	for _, nx := range []bool{false, true} {
		name := "MSET"
		if nx {
			name = "MSETNX"
		}
		t.Run(name, func(t *testing.T) {
			db, _ := persistentTestDB(t, 1<<20)
			key := []byte{'k', 0, 255}
			final := []byte{0, 255, 0}
			keyString := string(key)
			other := differentPersistentShard(keyString)
			if !nx {
				if ok, err := db.SetStringBytesWithOptions(key, []byte("old"), time.Minute.Milliseconds(), false, false, false); err != nil || !ok {
					t.Fatalf("seed with TTL = %t, %v", ok, err)
				}
			}
			version := watchKeyForTest(t, db, keyString)
			otherVersion := watchKeyForTest(t, db, other)
			args := [][]byte{key, []byte("first"), []byte(other), []byte("other"), key, final}
			if nx {
				if ok, err := db.MSetNXStringBytes(args); err != nil || !ok {
					t.Fatalf("MSETNX = %t, %v", ok, err)
				}
			} else if err := db.MSetStringBytes(args); err != nil {
				t.Fatal(err)
			}
			if ok, err := db.MSetNXStringBytes([][]byte{[]byte("missing"), []byte("new"), key, []byte("replace")}); err != nil || ok || db.Exists("missing") {
				t.Fatalf("MSETNX with live key = %t, %v; missing key exists = %t", ok, err, db.Exists("missing"))
			}
			clear(key)
			clear(final)
			requireString(t, db, keyString, "\x00\xff\x00")
			if deadline, exists := db.GetExpireTime(keyString); !exists || deadline != 0 {
				t.Fatalf("final TTL = %d, %t; want no TTL", deadline, exists)
			}
			if db.KeyVersion(keyString) != version+1 || db.KeyVersion(other) != otherVersion+1 {
				t.Fatal("batch did not update each touched key version exactly once")
			}
		})
	}
}
