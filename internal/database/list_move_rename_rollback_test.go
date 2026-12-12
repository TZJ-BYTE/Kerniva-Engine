package database

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/golog"
)

func TestListMoveAndRenameRollback(t *testing.T) {
	for _, operation := range []string{"LMOVE", "RENAME"} {
		for _, shards := range []string{"same shard", "different shards"} {
			t.Run(operation+"/"+shards, func(t *testing.T) {
				db, _ := persistentTestDB(t, 1<<20)
				source := "source"
				destination := samePersistentShard(source)
				if shards == "different shards" {
					destination = differentPersistentShard(source)
				}
				for key, value := range map[string]string{source: "first", destination: "second"} {
					if _, err := db.RPush(key, []string{value}); err != nil {
						t.Fatal(err)
					}
				}
				deadline := expireKeyForTest(t, db, source, time.Minute)
				sourceVersion := watchKeyForTest(t, db, source)
				destinationVersion := watchKeyForTest(t, db, destination)
				memory := db.GetStats()["used_memory_bytes"]
				writeBatch := db.writeBatch
				failure := errors.New("WAL write failed")
				db.writeBatch = func(ops []golog.WriteOp) error {
					if len(ops) != 2 {
						t.Fatalf("batch has %d writes, want 2", len(ops))
					}
					for _, op := range ops {
						if key := string(op.Key); (key != source && key != destination) || op.Delete != (key == source) {
							t.Fatalf("unexpected WAL operation for %q (delete=%t)", key, op.Delete)
						}
					}
					return failure
				}

				run := func() error {
					t.Helper()
					if operation == "LMOVE" {
						_, _, err := db.LMove(source, destination, true, false)
						return err
					}
					_, err := db.Rename(source, destination, false)
					return err
				}
				requireList := func(key string, want []string) {
					t.Helper()
					if got, err := db.LRange(key, 0, -1); err != nil || !reflect.DeepEqual(got, want) {
						t.Fatalf("LRANGE %q = %v, %v; want %v", key, got, err, want)
					}
				}
				if err := run(); !errors.Is(err, failure) {
					t.Fatalf("commit error = %v, want %v", err, failure)
				}
				requireList(source, []string{"first"})
				requireList(destination, []string{"second"})
				if expires, ok := db.GetExpireTime(source); !ok || expires != deadline {
					t.Fatalf("source deadline = %d, %t; want %d", expires, ok, deadline)
				}
				if db.KeyVersion(source) != sourceVersion || db.KeyVersion(destination) != destinationVersion || db.GetStats()["used_memory_bytes"] != memory {
					t.Fatal("failed commit changed watch versions or used memory")
				}

				db.writeBatch = writeBatch
				if err := run(); err != nil {
					t.Fatal(err)
				}
				if db.KeyVersion(source) != sourceVersion+1 || db.KeyVersion(destination) != destinationVersion+1 {
					t.Fatal("successful commit did not update both watch versions")
				}
				if _, exists := db.GetExpireTime(source); exists {
					t.Fatal("source still exists after successful commit")
				}
				wantList, wantDeadline := []string{"second", "first"}, int64(0)
				if operation == "RENAME" {
					wantList, wantDeadline = []string{"first"}, deadline
				}
				requireList(destination, wantList)
				if expires, ok := db.GetExpireTime(destination); !ok || expires != wantDeadline {
					t.Fatalf("%s destination deadline = %d, %t; want %d", operation, expires, ok, wantDeadline)
				}
			})
		}
	}
}

func TestListMoveAndRenameSameKey(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	key := "key"
	if _, err := db.RPush(key, []string{"first", "second"}); err != nil {
		t.Fatal(err)
	}
	deadline := expireKeyForTest(t, db, key, time.Minute)
	version := watchKeyForTest(t, db, key)
	memory := db.GetStats()["used_memory_bytes"]
	if ok, err := db.Rename(key, key, false); err != nil || !ok || db.KeyVersion(key) != version {
		t.Fatalf("RENAME = %t, %v; version = %d, want %d", ok, err, db.KeyVersion(key), version)
	}
	if moved, ok, err := db.LMove(key, key, true, false); err != nil || !ok || moved != "first" {
		t.Fatalf("LMOVE = %q, %t, %v", moved, ok, err)
	}
	if got, err := db.LRange(key, 0, -1); err != nil || !reflect.DeepEqual(got, []string{"second", "first"}) {
		t.Fatalf("list = %v, %v", got, err)
	}
	if expires, ok := db.GetExpireTime(key); !ok || expires != deadline {
		t.Fatalf("deadline = %d, %t; want %d", expires, ok, deadline)
	}
	if db.KeyVersion(key) != version+1 || db.GetStats()["used_memory_bytes"] != memory {
		t.Fatal("same-key move changed memory or failed to increment the watch version once")
	}
}
