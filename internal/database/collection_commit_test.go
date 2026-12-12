package database

import (
	"slices"
	"testing"
	"time"
)

func TestCollectionRemovalMissKeepsWatchVersion(t *testing.T) {
	db, _ := persistentTestDB(t, 4096)
	if _, err := db.HSet("hash", "field", "value"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.SAdd("set", []string{"member"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		key    string
		remove func(string, []string) (int64, error)
	}{
		{"hash", db.HDel},
		{"set", db.SRem},
	} {
		t.Run(tc.key, func(t *testing.T) {
			version := watchKeyForTest(t, db, tc.key)

			memory, sequence := db.usedMemory, db.goLog.Stats().LastSequence
			if count, err := tc.remove("missing-key", []string{"missing"}); count != 0 || err != nil {
				t.Fatalf("missing key: %d, %v", count, err)
			}
			if got := db.goLog.Stats().LastSequence; got != sequence {
				t.Fatalf("missing key wrote WAL: sequence %d, want %d", got, sequence)
			}
			if count, err := tc.remove(tc.key, []string{"missing"}); count != 0 || err != nil {
				t.Fatalf("missing member: %d, %v", count, err)
			}
			if got := db.goLog.Stats().LastSequence; got != sequence+1 {
				t.Errorf("existing key did not persist the access: sequence %d, want %d", got, sequence+1)
			}
			if db.KeyVersion(tc.key) != version || db.usedMemory != memory {
				t.Errorf("miss changed version or memory: %d, %d", db.KeyVersion(tc.key), db.usedMemory)
			}
		})
	}
}

func TestCollectionSetMoveCommit(t *testing.T) {
	for _, tc := range []struct {
		name        string
		destination string
		otherMember bool
		failCommit  bool
	}{
		{"same-singleton", "source", false, false},
		{"same-multiple", "source", true, false},
		{"distinct", "destination", false, false},
		{"failed-commit", "destination", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, cfg := persistentTestDB(t, 4096)
			members := []string{"member"}
			if tc.otherMember {
				members = append(members, "other")
			}
			if _, err := db.SAdd("source", members); err != nil {
				t.Fatal(err)
			}
			expiry := expireKeyForTest(t, db, "source", time.Hour)
			version, memory := watchKeyForTest(t, db, "source"), db.usedMemory
			if tc.failCommit {
				closeWALForTest(t, db)
			}
			if moved, err := db.SMove("source", tc.destination, "member"); !moved || (err != nil) != tc.failCommit {
				t.Fatalf("SMOVE: %v, %v", moved, err)
			}
			wantSource, wantTarget, wantTTL := members, []string(nil), expiry
			if !tc.failCommit {
				version++
				if tc.destination != "source" {
					wantSource, wantTarget, wantTTL = nil, []string{"member"}, 0
					// Only the key name changes in the resident size.
					memory += int64(len(tc.destination) - len("source"))
				} else if !tc.otherMember {
					// The existing singleton is removed and recreated without its TTL.
					wantTTL = 0
				}
			}
			check := func(db *Database) {
				t.Helper()
				for key, want := range map[string][]string{"source": wantSource, "destination": wantTarget} {
					got, err := db.SMembers(key)
					slices.Sort(got)
					if err != nil || !slices.Equal(got, want) {
						t.Errorf("SMEMBERS %s: %q, %v; want %q", key, got, err, want)
					}
				}
				if got, ok := db.GetExpireTime("source"); got != wantTTL || ok != (len(wantSource) > 0) {
					t.Errorf("source expiry = %d, %v; want %d, %v", got, ok, wantTTL, len(wantSource) > 0)
				}
				if db.usedMemory != memory {
					t.Errorf("used memory = %d, want %d", db.usedMemory, memory)
				}
			}
			check(db)
			if got := db.KeyVersion("source"); got != version {
				t.Errorf("source version = %d, want %d", got, version)
			}
			if !tc.failCommit {
				check(reopenDatabaseForTest(t, db, cfg))
			}
		})
	}
}
