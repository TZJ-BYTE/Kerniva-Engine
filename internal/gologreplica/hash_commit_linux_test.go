//go:build linux

package gologreplica

import (
	"maps"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestHashCommitReplicaRecovery(t *testing.T) {
	requireNativeTools(t)
	primary, root := t.TempDir(), t.TempDir()
	const key, binaryField = "hash", "field\x00\xff"
	fields := make(map[string]string)
	var sequence uint64

	// Closing the primary seals each group without waiting for a timer.
	seal := func(edits ...[2]string) {
		t.Helper()
		db, err := database.NewDatabaseWithConfig(0, &database.DatabaseConfig{
			Type: database.Persistent, DataDir: filepath.Join(primary, dbName(0)),
			Durability: "sync", GoLogGroupMax: 8, MaxMemoryPolicy: "noeviction",
		})
		check(t, err)
		defer func() { check(t, db.Close()) }()
		for _, edit := range edits {
			field, value := edit[0], edit[1]
			_, exists := fields[field]
			n, err := db.HSetMany(key, []string{field}, []string{value})
			check(t, err)
			if (exists && n != 0) || (!exists && n != 1) {
				t.Fatalf("HSET %q returned %d, existed=%v", field, n, exists)
			}
			fields[field] = value
			sequence++
		}
		stats := db.GetStats()["persistence"].(map[string]any)
		if stats["last_sequence"] != sequence || stats["sync_count"] != uint64(len(edits)) {
			t.Fatalf("want sequence %d and %d syncs, got %+v", sequence, len(edits), stats)
		}
	}
	seal([2]string{"counter", "0"})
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
	// The HTTP GET endpoint only exposes strings. Inspect the published hash.
	verify := func(f *Follower, seq uint64, want map[string]string) {
		t.Helper()
		db := f.byNumber[0]
		db.viewMu.RLock()
		defer db.viewMu.RUnlock()
		r := db.result.Load()
		if r.view == nil || r.status.Sequence != seq || r.view.Sequence != seq || r.view.values[key] == nil {
			t.Fatalf("missing hash or wrong cursor at %d: %+v", seq, r.status)
		}
		hash, ok := r.view.values[key].Value.(*datastruct.Hash)
		if !ok || hash == nil || !maps.Equal(hash.Data, want) {
			t.Fatalf("sequence %d: got %#v, want %q", seq, r.view.values[key].Value, want)
		}
	}

	f := open()
	poll(t, f)
	verify(f, sequence, fields)
	seal([2]string{"counter", "1"}, [2]string{binaryField, "\x00\xff"}, [2]string{"counter", "2"})
	poll(t, f)
	verify(f, sequence, fields)
	check(t, f.Close())

	prior, old := sequence, maps.Clone(fields)
	seal([2]string{"counter", "3"}, [2]string{"empty", ""})
	f = open()
	verify(f, prior, old)
	poll(t, f)
	verify(f, sequence, fields)
	check(t, f.Close())
	source.Close()
	verify(open(), sequence, fields)
}
