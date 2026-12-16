package database

import (
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
	"github.com/TZJ-BYTE/Kerniva/internal/golog"
)

func TestResidentExecutionCopy(t *testing.T) {
	db, _ := openGroupedGoLogTestDB(t, 4096)
	if err := db.SetStringBytes([]byte("s"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	field := "field"
	if _, err := db.HSet("h", field, "value"); err != nil {
		t.Fatal(err)
	}
	LockExecution(db)
	defer UnlockExecution(db)
	AllowIndependentReads(db, ReadExclusions{db: {"protected": {}}})
	never := func(int) ([]byte, bool) { t.Fatal("reserved a buffer on a miss or retry"); return nil, false }
	if _, handled, _ := db.TryCopyDuringExecution("protected", nil, never); handled {
		t.Fatal("admitted protected key")
	}
	if found, handled, err := db.TryCopyDuringExecution("missing", nil, never); !handled || found || err != nil {
		t.Fatal("incorrect miss")
	}
	for key, f := range map[string]*string{"s": nil, "h": &field} {
		dst := []byte(".....")
		found, handled, err := db.TryCopyDuringExecution(key, f, func(int) ([]byte, bool) { return dst, false })
		if !handled || !found || err != nil || string(dst) != "value" {
			t.Fatal(key, handled, found, err, dst)
		}
		dst[0] = 'x'
		_, _, err = db.TryCopyDuringExecution(key, f, func(int) ([]byte, bool) { return dst[:1], false })
		if !errors.Is(err, io.ErrShortBuffer) || string(dst) != "value" {
			t.Fatal("short copy or output alias", key, err, dst)
		}
	}
}

func TestResidentScriptReadDrain(t *testing.T) {
	db, _ := openGroupedGoLogTestDB(t, 1<<20)
	const size = 64 << 10
	if err := db.SetStringBytes([]byte("s"), make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	LockExecution(db)
	defer UnlockExecution(db)
	var allocated atomic.Uint64
	AllowScriptReads(db, ReadExclusions{db: {"protected": {}}}, &allocated)
	entered := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		found, handled, err := db.TryCopyDuringExecution("s", nil, func(n int) ([]byte, bool) {
			close(entered)
			// Keep the copy in flight until the script tries to drain it.
			g := db.executionGate()
			deadline := time.Now().Add(2 * time.Second)
			for g.points.TryRLock() {
				g.points.RUnlock()
				if time.Now().After(deadline) {
					return nil, false
				}
				runtime.Gosched()
			}
			return make([]byte, n), true
		})
		if !found || !handled {
			err = errors.New("unrelated read was not admitted")
		}
		finished <- err
	}()
	select {
	case <-entered:
	case err := <-finished:
		t.Fatalf("copy never started: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("copy stalled")
	}
	EndIndependentReads(db)
	if got := allocated.Load(); got != size {
		t.Fatalf("script resumed before response accounting: %d", got)
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
}

func TestFrozenMultiKeyCommit(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("fail=%t", fail), func(t *testing.T) {
			db, cfg := openGroupedGoLogTestDB(t, 1<<20)
			const a, b = "a", "b"
			peer := samePersistentShard(a)
			if err := db.MSetStringBytes([][]byte{[]byte(a), []byte("old"), []byte(peer), []byte("peer")}); err != nil {
				t.Fatal(err)
			}
			expiry := expireKeyForTest(t, db, a, time.Hour)
			expireKeyForTest(t, db, peer, time.Hour)
			if _, err := db.HSet("h", "f", ""); err != nil {
				t.Fatal(err)
			}
			used, seq := db.usedMemory, db.goLog.Stats().LastSequence
			av, bv := watchKeyForTest(t, db, a), watchKeyForTest(t, db, b)
			changed := db.ChangeChannel()
			fault := errors.New("frozen batch failure")
			before := db.writeBatch
			barrier := &persistentWriteBarrier{entered: make(chan struct{}), release: make(chan struct{})}
			defer barrier.unblock()
			db.writeBatch = func(ops []golog.WriteOp) error {
				if len(ops) != 2 {
					t.Errorf("unexpected %d operations", len(ops))
				}
				for _, op := range ops {
					if _, ok := db.mutation.before[string(op.Key)]; !ok {
						t.Errorf("unprotected write to %q", op.Key)
					}
				}
				close(barrier.entered)
				<-barrier.release
				if fail {
					return fault
				}
				return before(ops)
			}
			write := make(chan error, 1)
			go func() {
				write <- db.MSetStringBytes([][]byte{[]byte(a), []byte("temp"), []byte(b), []byte("bval"), []byte(a), []byte("last")})
			}()
			waitPersistentSignal(t, barrier.entered)
			if err := waitHotPersistentRead(db, peer); err != nil {
				t.Fatal(err)
			}
			// A resident lookup must not call getShard, touch the rollback
			// journal, expose either provisional value or expire live peers.
			for _, k := range []string{a, b} {
				if db.readResident(k, func(*datastruct.DataValue) { t.Errorf("read uncommitted %q", k) }) {
					t.Fatalf("did not retry %q under the ordinary lock", k)
				}
			}
			if got, found, err := db.HGet("h", "f"); err != nil || got != "" || !found {
				t.Fatalf("empty hash field: %q %t %v", got, found, err)
			}
			if _, found, err := db.GetStringCopy([]byte("absent")); found || err != nil {
				t.Fatalf("miss: %t %v", found, err)
			}
			if _, _, err := db.GetStringCopy([]byte("h")); !errors.Is(err, errWrongType) {
				t.Fatalf("wrong type: %v", err)
			}
			if _, err := db.CopyStringTo([]byte(peer), func(int) []byte { return nil }); !errors.Is(err, io.ErrShortBuffer) {
				t.Fatalf("short destination: %v", err)
			}
			if len(db.mutation.before) != 2 || db.KeyVersion(a) != av || db.KeyVersion(b) != bv {
				t.Fatal("read changed journal or batch published WATCH early")
			}
			select {
			case <-changed:
				t.Fatal("premature change notification")
			default:
			}

			// Hold a copy in progress when the WAL returns. Rollback or
			// publication must reacquire the resident lock before proceeding.
			copying, release := make(chan struct{}), make(chan struct{})
			copied := make(chan error, 1)
			go func() {
				key := []byte(peer)
				ok, err := db.CopyStringTo(key, func(n int) []byte {
					close(copying)
					<-release
					return key[:n]
				})
				if err == nil && (!ok || string(key[:4]) != "peer") {
					err = errors.New("aliased destination lost peer")
				}
				copied <- err
			}()
			waitPersistentSignal(t, copying)
			barrier.unblock()
			select {
			case err := <-write:
				close(release)
				t.Fatalf("completed before reader released: %v", err)
			case <-time.After(15 * time.Millisecond):
			}
			close(release)
			if err := waitPersistentError(t, copied); err != nil {
				t.Fatal(err)
			}
			err := waitPersistentError(t, write)
			if fail {
				if !errors.Is(err, fault) || db.usedMemory != used {
					t.Fatalf("rollback: %v, memory %d want %d", err, db.usedMemory, used)
				}
				if deadline, ok := db.GetExpireTime(a); !ok || deadline != expiry {
					t.Fatalf("lost old TTL: %d %v", deadline, ok)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				av++
				bv++
				seq++
				waitPersistentSignal(t, changed)
			}
			if db.KeyVersion(a) != av || db.KeyVersion(b) != bv || db.goLog.Stats().LastSequence != seq || db.pendingMemory.Load() != 0 {
				t.Fatal("wrong WATCH, sequence or pending budget")
			}
			check := func(db *Database) {
				requireString(t, db, peer, "peer")
				if fail {
					requireString(t, db, a, "old")
					if _, found, err := db.GetStringCopy([]byte(b)); found || err != nil {
						t.Fatalf("rolled-back insert visible: %v %v", found, err)
					}
				} else {
					requireString(t, db, a, "last")
					requireString(t, db, b, "bval")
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
		})
	}
}

func TestFrozenHashFallback(t *testing.T) {
	for _, mode := range []string{"new", "ttl", "tight"} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fail=%t", mode, fail), func(t *testing.T) {
				db, _ := persistentTestDB(t, 4096)
				const key = "target"
				peer := samePersistentShard(key)
				if err := db.SetStringBytes([]byte(peer), []byte("ok")); err != nil {
					t.Fatal(err)
				}
				if mode != "new" {
					if _, err := db.HSet(key, "f", "old"); err != nil {
						t.Fatal(err)
					}
				}
				var expiry int64
				if mode == "ttl" {
					expiry = expireKeyForTest(t, db, key, time.Hour)
				}
				if mode == "tight" {
					db.maxMemory = db.usedMemory
				}
				used, version, sequence := db.usedMemory, watchKeyForTest(t, db, key), db.goLog.Stats().LastSequence
				var fault error
				if fail {
					fault = errors.New("hash failure")
				}
				expected, present := "new", true
				var added int64
				if fail {
					expected = "old"
					if mode == "new" {
						expected, present = "", false
					}
				} else if mode == "new" {
					added = 1
				}
				barrier := blockPersistentKey(t, db, key, fault)
				done := make(chan error, 1)
				go func() {
					n, err := db.HSetMany(key, []string{"f", "f"}, []string{"temporary", "new"})
					if n != added {
						t.Errorf("created %d fields, want %d", n, added)
					}
					done <- err
				}()
				waitPersistentSignal(t, barrier.entered)
				if err := waitHotPersistentRead(db, peer); err != nil {
					t.Fatal(err)
				}
				if db.mutation == nil || db.KeyVersion(key) != version || db.pendingMemory.Load() != 0 {
					t.Fatal("expected an unpublished exclusive mutation")
				}
				read := make(chan error, 1)
				go func() {
					v, ok, err := db.HGet(key, "f")
					if err == nil && (v != expected || ok != present) {
						err = fmt.Errorf("HGET after commit: %q %v", v, ok)
					}
					read <- err
				}()
				select {
				case err := <-read:
					t.Fatalf("same-key read passed writer: %v", err)
				case <-time.After(15 * time.Millisecond):
				}
				barrier.unblock()
				if err := waitPersistentError(t, done); !errors.Is(err, fault) {
					t.Fatalf("write: %v, want %v", err, fault)
				}
				if err := waitPersistentError(t, read); err != nil {
					t.Fatal(err)
				}
				if !fail {
					sequence++
					version++
				}
				if db.goLog.Stats().LastSequence != sequence || db.KeyVersion(key) != version ||
					((mode != "new" || fail) && db.usedMemory != used) || db.pendingMemory.Load() != 0 {
					t.Fatal("unexpected commit state")
				}
				if at, _ := db.GetExpireTime(key); at != expiry {
					t.Fatalf("expiry %d want %d", at, expiry)
				}
			})
		}
	}
}

func TestFrozenLazyExpiry(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("fail=%t", fail), func(t *testing.T) {
			db, _ := openGroupedGoLogTestDB(t, 4096)
			const key = "expired"
			peer := samePersistentShard(key)
			if err := db.SetStringBytes([]byte(peer), []byte("ok")); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(-time.Second).UnixMilli()
			if err := db.Set(key, &datastruct.DataValue{Value: &datastruct.String{Data: "old"}, ExpireTime: deadline}); err != nil {
				t.Fatal(err)
			}
			memory, seq, version := db.usedMemory, db.goLog.Stats().LastSequence, watchKeyForTest(t, db, key)
			var fault error
			if fail {
				fault = errors.New("expiry failure")
			}
			barrier := blockPersistentKey(t, db, key, fault)
			done := make(chan error, 1)
			go func() {
				_, found, err := db.GetStringCopy([]byte(key))
				if found {
					err = errors.New("expired key visible")
				}
				done <- err
			}()
			waitPersistentSignal(t, barrier.entered)
			if err := waitHotPersistentRead(db, peer); err != nil {
				t.Fatal(err)
			}
			if db.KeyVersion(key) != version {
				t.Fatal("early expiry notification")
			}
			barrier.unblock()
			if err := waitPersistentError(t, done); err != nil {
				t.Fatal(err)
			}
			raw := db.shards[getShardIndex(key)].data[key]
			if fail {
				if raw == nil || raw.ExpireTime != deadline || memory != db.usedMemory || db.persistenceLastError.Load() == nil {
					t.Fatal("failed expiry did not restore physical state")
				}
			} else {
				seq++
				version++
				if raw != nil || db.usedMemory >= memory {
					t.Fatal("successful expiry retained physical state")
				}
			}
			if db.KeyVersion(key) != version || db.goLog.Stats().LastSequence != seq {
				t.Fatal("unexpected expiry sequence or version")
			}
		})
	}
}
