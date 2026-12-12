package database

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestPersistentHashCommitIsolation(t *testing.T) {
	t.Run("single", func(t *testing.T) {
		testPersistentHashCommitIsolation(t, []string{"f"}, []string{"new"}, 0)
	})
	t.Run("multi", func(t *testing.T) {
		testPersistentHashCommitIsolation(t, []string{"f", "g", "g"}, []string{"new", "tmp", "last"}, 1)
	})
}

func testPersistentHashCommitIsolation(t *testing.T, fields, values []string, wantAdded int64) {
	db, _ := persistentTestDB(t, 1<<20)
	const key = "hash"
	other := samePersistentShard(key)
	if _, err := db.HSet(key, "f", "old"); err != nil {
		t.Fatal(err)
	}
	if err := db.SetStringBytes([]byte(other), []byte("other")); err != nil {
		t.Fatal(err)
	}
	version := watchKeyForTest(t, db, key)
	sequence := db.goLog.Stats().LastSequence
	changed := db.ChangeChannel()
	barrier := blockPersistentKey(t, db, key, nil)
	write := make(chan error, 1)
	go func() {
		n, err := db.HSetMany(key, fields, values)
		if err == nil && n != wantAdded {
			err = fmt.Errorf("created %d, want %d", n, wantAdded)
		}
		write <- err
	}()
	waitPersistentSignal(t, barrier.entered)
	if err := waitHotPersistentRead(db, other); err != nil {
		t.Fatal(err)
	}
	if db.KeyVersion(key) != version || db.pendingMemory.Load() <= 0 {
		t.Fatal("incorrect pending state")
	}
	select {
	case <-changed:
		t.Fatal("notified before commit")
	default:
	}
	read := make(chan error, 1)
	go func() {
		v, found, err := db.HGet(key, "f")
		if err == nil && (!found || v != "new") {
			err = fmt.Errorf("HGET = %q, %v", v, found)
		}
		read <- err
	}()
	select {
	case err := <-read:
		t.Fatalf("read passed pending commit: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if err := waitHotPersistentRead(db, other); err != nil {
		t.Fatal(err)
	}
	barrier.unblock()
	if err := waitPersistentError(t, write); err != nil {
		t.Fatal(err)
	}
	if err := waitPersistentError(t, read); err != nil {
		t.Fatal(err)
	}
	waitPersistentSignal(t, changed)
	if db.KeyVersion(key) != version+1 || db.pendingMemory.Load() != 0 || db.goLog.Stats().LastSequence != sequence+1 {
		t.Fatal("incorrect published state")
	}
	if wantAdded == 1 {
		if v, found, err := db.HGet(key, "g"); err != nil || !found || v != "last" {
			t.Fatalf("duplicate field = %q, %v, %v", v, found, err)
		}
	}
}

func TestPersistentHashFailedCommit(t *testing.T) {
	t.Run("single", func(t *testing.T) {
		testPersistentHashFailedCommit(t, []string{"added"}, []string{"never"})
	})
	t.Run("multi", func(t *testing.T) {
		testPersistentHashFailedCommit(t, []string{"added", "existing", "added"}, []string{"tmp", strings.Repeat("x", 4096), "never"})
	})
}

func testPersistentHashFailedCommit(t *testing.T, fields, values []string) {
	db, cfg := openGroupedGoLogTestDB(t, 1<<20)
	const key = "hash"
	other := samePersistentShard(key)
	if _, err := db.HSet(key, "existing", "old"); err != nil {
		t.Fatal(err)
	}
	if err := db.SetStringBytes([]byte(other), []byte("x")); err != nil {
		t.Fatal(err)
	}
	version := watchKeyForTest(t, db, key)
	memory, sequence := db.usedMemory, db.goLog.Stats().LastSequence
	failure := errors.New("commit failed")
	barrier := blockPersistentKey(t, db, key, failure)
	write := make(chan error, 1)
	go func() {
		n, err := db.HSetMany(key, fields, values)
		if n != 0 {
			err = fmt.Errorf("failed HSET reported %d new fields", n)
		}
		write <- err
	}()
	waitPersistentSignal(t, barrier.entered)
	var inputs int64
	for i, field := range fields {
		inputs += int64(len(field) + len(values[i]) + datastruct.HashFieldOverhead)
	}
	if reserved := db.pendingMemory.Load(); reserved < inputs || atomic.LoadInt64(&db.usedMemory) != memory+reserved || memory+reserved > db.maxMemory {
		t.Fatalf("reserved %d for a batch with %d bytes of inputs", reserved, inputs)
	}
	concurrent := make(chan error, 1)
	go func() { concurrent <- db.SetStringBytes([]byte(other), []byte("new")) }()
	if err := waitPersistentError(t, concurrent); err != nil {
		t.Fatal(err)
	}
	changed := db.ChangeChannel()
	barrier.unblock()
	if err := waitPersistentError(t, write); !errors.Is(err, failure) {
		t.Fatalf("write error = %v", err)
	}
	select {
	case <-changed:
		t.Fatal("failed HSET notified")
	default:
	}
	if db.pendingMemory.Load() != 0 || db.usedMemory != memory+2 || db.KeyVersion(key) != version || db.goLog.Stats().LastSequence != sequence+1 {
		t.Fatal("failed HSET changed memory, WATCH or log sequence")
	}
	check := func(db *Database) {
		t.Helper()
		requireString(t, db, other, "new")
		if _, ok, err := db.HGet(key, "added"); err != nil || ok {
			t.Fatalf("uncommitted field visible: %v %v", ok, err)
		}
		if v, ok, err := db.HGet(key, "existing"); err != nil || !ok || v != "old" {
			t.Fatalf("lost original field: %q %v %v", v, ok, err)
		}
	}
	check(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewDatabaseWithConfig(0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	check(reopened)
}

func TestPersistentHashOrderedWrites(t *testing.T) {
	db, cfg := openGroupedGoLogTestDB(t, 1<<20)
	const key = "hash"
	if _, err := db.HSet(key, "old", "initial"); err != nil {
		t.Fatal(err)
	}
	memory, sequence := db.usedMemory, db.goLog.Stats().LastSequence
	version := watchKeyForTest(t, db, key)
	barrier := blockPersistentKey(t, db, key, nil)
	first, second := make(chan error, 1), make(chan error, 1)
	field, value := []byte("new"), []byte("a\x00b")
	go func() {
		n, err := db.HSetMany(key,
			[]string{"old", "new", bytesToString(field)},
			[]string{"updated", "tmp", bytesToString(value)})
		if err == nil && n != 1 {
			err = fmt.Errorf("created = %d", n)
		}
		first <- err
	}()
	waitPersistentSignal(t, barrier.entered)
	go func() {
		n, err := db.HSet(key, "old", "x")
		if err == nil && n != 0 {
			err = fmt.Errorf("created = %d", n)
		}
		second <- err
	}()
	select {
	case err := <-second:
		t.Fatalf("second write bypassed first: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if barrier.calls.Load() != 1 {
		t.Fatal("second write entered storage before the first returned")
	}
	barrier.unblock()
	for _, result := range []chan error{first, second} {
		if err := waitPersistentError(t, result); err != nil {
			t.Fatal(err)
		}
	}
	clear(field)
	clear(value)
	wantMemory := memory + datastruct.HashFieldOverhead + int64(len(field)+len(value)+len("x")-len("initial"))
	if db.KeyVersion(key) != version+2 || db.pendingMemory.Load() != 0 || db.goLog.Stats().LastSequence != sequence+2 {
		t.Fatal("incorrect final state")
	}
	check := func(db *Database) {
		t.Helper()
		if db.usedMemory != wantMemory {
			t.Fatalf("used = %d want %d", db.usedMemory, wantMemory)
		}
		for f, want := range map[string]string{"new": "a\x00b", "old": "x"} {
			if got, found, err := db.HGet(key, f); err != nil || !found || got != want {
				t.Fatalf("HGET %q = %q %v %v", f, got, found, err)
			}
		}
	}
	check(db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewDatabaseWithConfig(0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	check(reopened)
}

func TestPersistentHashFallback(t *testing.T) {
	db, _ := persistentTestDB(t, 4096)
	if _, err := db.HSet("h", "f", "one"); err != nil {
		t.Fatal(err)
	}
	db.maxMemory = db.usedMemory
	if n, err := db.HSet("h", "f", "two"); n != 0 || err != nil {
		t.Fatalf("exact budget: %d %v", n, err)
	}
	if n, err := db.HSetMany("h", []string{"f", "f"}, []string{"temporary", "two"}); n != 0 || err != nil {
		t.Fatalf("duplicate fields at exact budget: %d %v", n, err)
	}
	version, seq := watchKeyForTest(t, db, "h"), db.goLog.Stats().LastSequence
	if n, err := db.HSetMany("h", []string{"missing"}, []string{"x"}); n != 0 || err == nil {
		t.Fatalf("over budget: %d %v", n, err)
	}
	if n, err := db.HSetMany("h", []string{"f", "missing"}, []string{"bad", "x"}); n != 0 || err == nil {
		t.Fatalf("partial update over budget: %d %v", n, err)
	}
	if db.KeyVersion("h") != version || db.usedMemory != db.maxMemory || db.pendingMemory.Load() != 0 || db.goLog.Stats().LastSequence != seq {
		t.Fatal("OOM changed state")
	}
	if v, ok, err := db.HGet("h", "f"); v != "two" || !ok || err != nil {
		t.Fatalf("original value: %q %v %v", v, ok, err)
	}
	db.maxMemory = 4096
	expiry := expireKeyForTest(t, db, "h", time.Hour)
	if n, err := db.HSet("h", "new", "value"); n != 1 || err != nil {
		t.Fatalf("add to TTL hash: %d %v", n, err)
	}
	if n, err := db.HSetMany("h", []string{"new", "extra"}, []string{"change", ""}); n != 1 || err != nil {
		t.Fatalf("batch update to TTL hash: %d %v", n, err)
	}
	if got, ok := db.GetExpireTime("h"); !ok || got != expiry {
		t.Fatalf("expiry = %d %v", got, ok)
	}
}

func TestPersistentHashFinalSnapshot(t *testing.T) {
	db, _ := persistentTestDB(t, 4096)
	if _, err := db.HSet("h", "f", "before"); err != nil {
		t.Fatal(err)
	}
	barrier := blockPersistentKey(t, db, "h", nil)
	write := make(chan error, 1)
	go func() { _, err := db.HSet("h", "f", "after"); write <- err }()
	waitPersistentSignal(t, barrier.entered)
	dir := t.TempDir()
	saved := make(chan error, 1)
	go func() { saved <- saveSnapshot(dir, []*Database{db}, true) }()
	select {
	case err := <-saved:
		t.Fatalf("snapshot passed pending commit: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	barrier.unblock()
	if err := waitPersistentError(t, write); err != nil {
		t.Fatal(err)
	}
	if err := waitPersistentError(t, saved); err != nil {
		t.Fatal(err)
	}
	if _, err := db.HSet("h", "f", "closed"); !errors.Is(err, errDatabaseClosed) {
		t.Fatalf("HSET after close: %v", err)
	}
	restored := NewDatabase(0)
	defer restored.Close()
	if err := LoadSnapshot(dir, []*Database{restored}); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := restored.HGet("h", "f"); v != "after" || !ok || err != nil {
		t.Fatalf("restored value: %q %v %v", v, ok, err)
	}
}
