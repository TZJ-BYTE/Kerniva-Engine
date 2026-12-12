package database

import (
	"math"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestStringWriteRejectsUnrepresentableValues(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	key := []byte("number")
	value := strconv.FormatFloat(math.MaxFloat64, 'g', -1, 64)
	if err := db.SetStringBytes(key, []byte(value)); err != nil {
		t.Fatal(err)
	}
	version, memory := watchKeyForTest(t, db, string(key)), db.usedMemory

	t.Run("float-overflow", func(t *testing.T) {
		if got, err := db.IncrByFloatStringBytes(key, math.MaxFloat64); got != "" || err == nil || !strings.Contains(err.Error(), "Infinity") {
			t.Errorf("overflow result = %q, %v", got, err)
		}
		if got, ok, err := db.GetStringCopy(key); got != value || !ok || err != nil {
			t.Errorf("stored number after overflow = %q, %v, %v", got, ok, err)
		}
	})
	t.Run("non-finite-delta", func(t *testing.T) {
		for _, delta := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
			missing := []byte(strconv.FormatFloat(delta, 'g', -1, 64))
			if got, err := db.IncrByFloatStringBytes(missing, delta); got != "" || err == nil {
				t.Errorf("non-finite increment %v = %q, %v", delta, got, err)
			}
			if db.Exists(string(missing)) {
				t.Errorf("non-finite increment %v created a key", delta)
			}
		}
	})
	t.Run("range-overflow", func(t *testing.T) {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("SETRANGE panicked: %v", r)
			}
		}()
		for _, k := range [][]byte{key, []byte("missing")} {
			if got, err := db.SetRangeStringBytes(k, math.MaxInt, []byte("x")); got != 0 || err == nil {
				t.Errorf("SETRANGE %q = %d, %v", k, got, err)
			}
		}
		if got, err := db.SetRangeStringBytes(key, math.MaxInt, nil); got != int64(len(value)) || err != nil {
			t.Errorf("empty SETRANGE = %d, %v", got, err)
		}
	})
	if db.KeyVersion(string(key)) != version || db.usedMemory != memory {
		t.Errorf("failed writes changed version or memory: %d, %d; want %d, %d",
			db.KeyVersion(string(key)), db.usedMemory, version, memory)
	}
}

func TestStringEditSizeChecks(t *testing.T) {
	db, err := NewDatabaseWithConfig(0, &DatabaseConfig{MaxMemory: 1024})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	key := []byte("bytes")
	if err := db.SetStringBytes(key, []byte{128}); err != nil {
		t.Fatal(err)
	}
	if got, err := db.IncrByFloatStringBytes([]byte("negative-zero"), math.Copysign(0, -1)); got != "-0" || err != nil {
		t.Fatalf("INCRBYFLOAT missing negative zero = %q, %v", got, err)
	}
	if got, err := db.GetBitStringBytes(key, 1<<35); got != 0 || err != nil {
		t.Fatalf("GETBIT beyond index range = %d, %v", got, err)
	}
	if got, err := db.SetBitStringBytes(key, 1<<35, 0); got != 0 || err == nil {
		t.Fatalf("SETBIT beyond index range = %d, %v", got, err)
	}
	if got, err := db.SetRangeStringBytes(key, 1023, []byte("x")); got != 0 || err == nil || !strings.HasPrefix(err.Error(), "OOM") {
		t.Fatalf("over-budget SETRANGE = %d, %v", got, err)
	}
	requireString(t, db, string(key), "\x80")

	wrong := []byte("list")
	if _, err := db.LPush(string(wrong), []string{"item"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.SetBitStringBytes(wrong, 1<<35, 0); err == nil || !strings.HasPrefix(err.Error(), "WRONGTYPE") {
		t.Errorf("SETBIT wrong type and oversized = %v", err)
	}
	if _, err := db.SetRangeStringBytes(wrong, math.MaxInt, []byte("x")); err == nil || !strings.HasPrefix(err.Error(), "WRONGTYPE") {
		t.Errorf("SETRANGE wrong type and overflowing offset = %v", err)
	}
}

func TestStringEditWALAndRollback(t *testing.T) {
	db, cfg := persistentTestDB(t, 4096)
	key := []byte("key")
	expiry := time.Now().Add(time.Hour).UnixMilli()
	if ok, err := db.SetStringBytesWithExpiryOptions(key, []byte("a"), 0, expiry, false, false, false); !ok || err != nil {
		t.Fatalf("seed string: %v, %v", ok, err)
	}
	version := watchKeyForTest(t, db, string(key))
	sequence := db.goLog.Stats().LastSequence
	if got, err := db.SetRangeStringBytes(key, 2, nil); got != 1 || err != nil {
		t.Fatalf("empty SETRANGE = %d, %v", got, err)
	}
	if db.KeyVersion(string(key)) != version || db.goLog.Stats().LastSequence != sequence {
		t.Fatal("empty SETRANGE changed the key")
	}
	if got, err := db.SetRangeStringBytes(key, 2, []byte("b")); got != 3 || err != nil {
		t.Fatalf("SETRANGE: %d, %v", got, err)
	}
	if got, err := db.SetBitStringBytes(key, 8, 1); got != 0 || err != nil {
		t.Fatalf("SETBIT: %d, %v", got, err)
	}
	db = reopenDatabaseForTest(t, db, cfg)
	version = watchKeyForTest(t, db, string(key))
	memory := db.usedMemory
	closeWALForTest(t, db)
	if _, err := db.SetRangeStringBytes(key, 5, []byte("x")); err == nil {
		t.Fatal("SETRANGE succeeded after closing the WAL")
	}
	requireString(t, db, string(key), "a\x80b")
	if got, ok := db.GetExpireTime(string(key)); got != expiry || !ok {
		t.Errorf("expiry after reopen and rollback = %d, %v; want %d", got, ok, expiry)
	}
	if db.KeyVersion(string(key)) != version || db.usedMemory != memory {
		t.Error("failed SETRANGE changed WATCH or accounted memory")
	}
}
