//go:build linux

package gologreplica

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestIsolatedCommitReplicaRecovery(t *testing.T) {
	requireNativeTools(t)
	primary, root := t.TempDir(), t.TempDir()
	deadline := time.Now().Add(time.Hour).UnixMilli()
	openPrimary := func() *database.Database {
		t.Helper()
		db, err := database.NewDatabaseWithConfig(0, &database.DatabaseConfig{
			Type: database.Persistent, DataDir: filepath.Join(primary, dbName(0)),
			Durability: "sync", GoLogGroupMax: 1, GoLogSegmentAge: time.Hour, MaxMemoryPolicy: "noeviction",
		})
		check(t, err)
		t.Cleanup(func() { db.Close() })
		return db
	}
	stats := func(db *database.Database, seq, syncs uint64) {
		t.Helper()
		s := db.GetStats()["persistence"].(map[string]any)
		if s["last_sequence"] != seq || s["sync_count"] != syncs || s["log_group_max"] != 1 {
			t.Fatalf("want sequence %d and %d direct syncs, got %+v", seq, syncs, s)
		}
	}
	db := openPrimary()
	_, err := db.HSetMany("h", []string{"keep", "field"}, []string{"", "old"})
	check(t, err)
	ok, err := db.PExpireAt("h", deadline)
	check(t, err)
	if !ok {
		t.Fatal("PEXPIREAT missed newly created hash")
	}
	check(t, db.MSetStringBytes([][]byte{[]byte("a"), []byte("old"), []byte("b"), []byte("old"), []byte("c"), []byte("old")}))
	stats(db, 3, 3)
	check(t, db.Close())

	handler, err := NewSource(primary)
	check(t, err)
	source := httptest.NewServer(handler)
	defer source.Close()
	open := func() *Follower {
		t.Helper()
		f, err := OpenFollower(root, source.URL, []int{0})
		check(t, err)
		t.Cleanup(func() { f.Close() })
		return f
	}
	verifyHash := func(f *Follower, seq uint64, field string) {
		t.Helper()
		replica := f.byNumber[0]
		replica.viewMu.RLock()
		defer replica.viewMu.RUnlock()
		r := replica.result.Load()
		if r.view == nil || r.status.Sequence != seq || r.view.Sequence != seq || r.view.values["h"] == nil {
			t.Fatalf("missing hash or wrong cursor at %d: %+v", seq, r.status)
		}
		v := r.view.values["h"]
		h, ok := v.Value.(*datastruct.Hash)
		if !ok || h == nil || !maps.Equal(h.Data, map[string]string{"keep": "", "field": field}) || v.ExpireTime != deadline {
			t.Fatalf("sequence %d: hash=%#v expiry=%d, want field=%q expiry=%d", seq, v.Value, v.ExpireTime, field, deadline)
		}
	}
	verify := func(f *Follower, seq uint64, field, a, b string, deleted bool) {
		t.Helper()
		verifyHash(f, seq, field)
		expectGet(t, f, 0, "a", http.StatusOK, a)
		if deleted {
			expectGet(t, f, 0, "b", http.StatusNotFound, "")
			expectGet(t, f, 0, "c", http.StatusNotFound, "")
		} else {
			expectGet(t, f, 0, "b", http.StatusOK, b)
			expectGet(t, f, 0, "c", http.StatusOK, "old")
		}
	}

	f := open()
	poll(t, f)
	verify(f, 3, "old", "old", "old", false)
	db = openPrimary()
	_, err = db.HSetMany("h", []string{"field"}, []string{"new"})
	check(t, err)
	check(t, db.MSetStringBytes([][]byte{[]byte("a"), []byte("left"), []byte("b"), []byte("right")}))
	stats(db, 5, 2)
	poll(t, f) // The active segment is durable but not yet sealed.
	verify(f, 3, "old", "old", "old", false)
	check(t, db.Close())
	poll(t, f)
	verify(f, 5, "new", "left", "right", false)

	db = openPrimary()
	n, err := db.DeleteManyWithError([]string{"b", "c"})
	check(t, err)
	if n != 2 {
		t.Fatalf("DEL after reopen removed %d keys, want 2", n)
	}
	stats(db, 6, 1)
	check(t, db.Close())
	poll(t, f)
	verify(f, 6, "new", "left", "", true)
	check(t, f.Close())
	source.Close()
	verify(open(), 6, "new", "left", "", true)
}
