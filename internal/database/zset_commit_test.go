package database

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestZSetRemovalMissCommit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		remove func(*Database, string) (int64, error)
		write  bool
	}{
		{"member", func(db *Database, key string) (int64, error) {
			return db.ZRem(key, []string{"missing"})
		}, true},
		{"score", func(db *Database, key string) (int64, error) {
			return db.ZRemRangeByScore(key, 2, 3)
		}, true},
		{"rank", func(db *Database, key string) (int64, error) {
			return db.ZRemRangeByRank(key, 2, 3)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := persistentTestDB(t, 4096)
			const key = "z"
			addZSetCommitMembers(t, db, key, datastruct.ZSetMember{Member: "a", Score: 1})
			expiry := expireKeyForTest(t, db, key, time.Hour)
			version, memory, sequence := watchKeyForTest(t, db, key), db.usedMemory, db.goLog.Stats().LastSequence
			sh := db.getShard(key)
			sh.lock.Lock()
			sh.data[key].LastAccessedAt = 1
			sh.lock.Unlock()

			if n, err := tc.remove(db, "absent"); n != 0 || err != nil {
				t.Fatalf("removing from absent key = %d, %v", n, err)
			}
			if got := db.goLog.Stats().LastSequence; got != sequence {
				t.Fatalf("absent key wrote WAL: sequence = %d, want %d", got, sequence)
			}
			if n, err := tc.remove(db, key); n != 0 || err != nil {
				t.Fatalf("removing absent member = %d, %v", n, err)
			}
			sh.lock.RLock()
			touched := sh.data[key].LastAccessedAt > 1
			sh.lock.RUnlock()
			if touched != tc.write {
				t.Errorf("LRU updated = %v, want %v", touched, tc.write)
			}
			if tc.write {
				sequence++
			}
			if got := db.goLog.Stats().LastSequence; got != sequence {
				t.Errorf("WAL sequence = %d, want %d", got, sequence)
			}
			checkZSetCommitState(t, db, key, []string{"a", "1"}, expiry)
			if db.KeyVersion(key) != version || db.usedMemory != memory {
				t.Errorf("miss changed WATCH or memory: version=%d memory=%d, want %d and %d", db.KeyVersion(key), db.usedMemory, version, memory)
			}
		})
	}
}

func TestZSetCommitAndRecovery(t *testing.T) {
	for _, tc := range []struct {
		name     string
		apply    func(*Database) error
		want     []string
		keepTTL  bool
		wantErr  string
		closeLog bool
	}{
		{
			name: "increment",
			apply: func(db *Database) error {
				_, err := db.ZIncrBy("z", "a", 3)
				return err
			},
			want: []string{"b", "2", "a", "4"}, keepTTL: true,
		},
		{
			name: "delete-last",
			apply: func(db *Database) error {
				_, err := db.ZRem("z", []string{"a", "b"})
				return err
			},
		},
		{
			name: "union-overwrites-source",
			apply: func(db *Database) error {
				_, err := db.ZUnionStore("z", []string{"z", "other"}, []float64{2, 1}, "SUM")
				return err
			},
			want: []string{"b", "4", "c", "4", "a", "5"},
		},
		{
			name: "over-budget",
			apply: func(db *Database) error {
				_, err := db.ZAdd("z", []datastruct.ZSetMember{{Member: "a", Score: 9}, {Member: strings.Repeat("x", 8192), Score: -1}})
				return err
			},
			wantErr: "OOM",
		},
		{
			name: "put-wal-failure",
			apply: func(db *Database) error {
				_, err := db.ZIncrBy("z", "a", 3)
				return err
			},
			closeLog: true,
		},
		{
			name: "delete-wal-failure",
			apply: func(db *Database) error {
				_, err := db.ZRem("z", []string{"a", "b"})
				return err
			},
			closeLog: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, cfg := persistentTestDB(t, 4096)
			addZSetCommitMembers(t, db, "z", datastruct.ZSetMember{Member: "b", Score: 2}, datastruct.ZSetMember{Member: "a", Score: 1})
			addZSetCommitMembers(t, db, "other", datastruct.ZSetMember{Member: "a", Score: 3}, datastruct.ZSetMember{Member: "c", Score: 4})
			expiry := expireKeyForTest(t, db, "z", time.Hour)
			version, otherVersion := watchKeyForTest(t, db, "z"), watchKeyForTest(t, db, "other")
			memory, sequence := db.usedMemory, db.goLog.Stats().LastSequence
			if tc.closeLog {
				closeWALForTest(t, db)
			}
			err := tc.apply(db)
			want, wantExpiry := tc.want, int64(0)
			if tc.closeLog || tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("mutation error = %v, want failure containing %q", err, tc.wantErr)
				}
				want, wantExpiry = []string{"a", "1", "b", "2"}, expiry
				if db.usedMemory != memory {
					t.Errorf("failed write changed memory to %d, want %d", db.usedMemory, memory)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if tc.keepTTL {
					wantExpiry = expiry
				}
				version++
				sequence++
			}
			if db.KeyVersion("z") != version || db.KeyVersion("other") != otherVersion {
				t.Errorf("WATCH versions = (%d, %d), want (%d, %d)", db.KeyVersion("z"), db.KeyVersion("other"), version, otherVersion)
			}
			checkZSetCommitState(t, db, "z", want, wantExpiry)
			checkZSetCommitState(t, db, "other", []string{"a", "3", "c", "4"}, 0)
			if db.usedMemory <= 0 || db.usedMemory > cfg.MaxMemory || len(want) == 0 && db.usedMemory >= memory {
				t.Errorf("unexpected memory after mutation: %d (before %d, budget %d)", db.usedMemory, memory, cfg.MaxMemory)
			}
			reopened := reopenDatabaseForTest(t, db, cfg)
			checkZSetCommitState(t, reopened, "z", want, wantExpiry)
			checkZSetCommitState(t, reopened, "other", []string{"a", "3", "c", "4"}, 0)
			if got := reopened.goLog.Stats().LastSequence; got != sequence {
				t.Errorf("recovered WAL sequence = %d, want %d", got, sequence)
			}
			version = watchKeyForTest(t, reopened, "z")
			if _, err := reopened.ZIncrBy("z", "a", 1); err != nil || reopened.KeyVersion("z") != version+1 {
				t.Errorf("post-restart mutation: WATCH version = %d, want %d; error = %v", reopened.KeyVersion("z"), version+1, err)
			}
		})
	}
}

func addZSetCommitMembers(t *testing.T, db *Database, key string, members ...datastruct.ZSetMember) {
	t.Helper()
	if n, err := db.ZAdd(key, members); n != int64(len(members)) || err != nil {
		t.Fatalf("ZADD %q = %d, %v", key, n, err)
	}
}

func expireKeyForTest(t *testing.T, db *Database, key string, ttl time.Duration) int64 {
	t.Helper()
	expiry := time.Now().Add(ttl).UnixMilli()
	if ok, err := db.PExpireAt(key, expiry); !ok || err != nil {
		t.Fatalf("PEXPIREAT %q = %v, %v", key, ok, err)
	}
	return expiry
}

func checkZSetCommitState(t *testing.T, db *Database, key string, want []string, expiry int64) {
	t.Helper()
	if got, err := db.ZRange(key, 0, -1, false, true); err != nil || !slices.Equal(got, want) {
		t.Errorf("ZRANGE %q = %v, %v; want %v", key, got, err, want)
	}
	if got, exists := db.GetExpireTime(key); got != expiry || exists != (len(want) > 0) {
		t.Errorf("%q expiry = %d, exists = %v; want %d, %v", key, got, exists, expiry, len(want) > 0)
	}
}

func closeWALForTest(t *testing.T, db *Database) {
	t.Helper()
	if err := db.goLog.Close(); err != nil {
		t.Fatalf("close WAL: %v", err)
	}
}

func reopenDatabaseForTest(t *testing.T, db *Database, cfg *DatabaseConfig) *Database {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatalf("close database before reopening: %v", err)
	}
	return reopenColdStreamDatabase(t, cfg)
}
