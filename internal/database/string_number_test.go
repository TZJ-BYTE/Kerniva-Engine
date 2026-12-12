package database

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestStringNumberResidentBudgetAndConversion(t *testing.T) {
	for _, tc := range []struct {
		name  string
		want  string
		apply func(*Database, []byte) error
	}{
		{"integer", "10", func(db *Database, key []byte) error {
			_, err := db.IncrStringBytes(key)
			return err
		}},
		{"float", "9.5", func(db *Database, key []byte) error {
			_, err := db.IncrByFloatStringBytes(key, 0.5)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := NewDatabase(0)
			defer db.Close()
			const key = "counter"
			if err := db.Set(key, &datastruct.DataValue{Value: &datastruct.String{Data: "9"}}); err != nil {
				t.Fatal(err)
			}
			version, initial := watchKeyForTest(t, db, key), db.usedMemory
			delta := int64(len(tc.want) - 1)
			db.maxMemory = initial + delta - 1
			if err := tc.apply(db, []byte(key)); err == nil || !strings.HasPrefix(err.Error(), "OOM") {
				t.Fatalf("over-budget update = %v", err)
			}
			requireString(t, db, key, "9")
			if db.usedMemory != initial || db.KeyVersion(key) != version {
				t.Fatal("rejected update changed accounted memory or WATCH")
			}

			db.maxMemory++
			if err := tc.apply(db, []byte(key)); err != nil {
				t.Fatal(err)
			}
			requireString(t, db, key, tc.want)
			if db.usedMemory != db.maxMemory || db.KeyVersion(key) != version+1 {
				t.Fatal("accepted update did not account for the exact size or publish one version")
			}
			dv, ok := db.Get(key)
			if !ok {
				t.Fatal("updated key missing")
			}
			if _, ok := dv.Value.(*datastruct.BytesString); !ok {
				t.Errorf("updated value has type %T, want *datastruct.BytesString", dv.Value)
			}
		})
	}
}

func TestStringNumberTTLAndInvalidInput(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	if err := db.Set("expired", &datastruct.DataValue{
		Value:      &datastruct.String{Data: "5"},
		ExpireTime: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := db.IncrByFloatStringBytes([]byte("expired"), math.Copysign(0, -1)); got != "-0" || err != nil {
		t.Fatalf("expired INCRBYFLOAT = %q, %v", got, err)
	}
	if got, ok := db.GetExpireTime("expired"); !ok || got != 0 {
		t.Errorf("recreated value expiry = %d, %v", got, ok)
	}
	if err := db.SetStringBytes([]byte("empty"), nil); err != nil {
		t.Fatal(err)
	}
	for _, ttl := range []time.Duration{0, time.Hour} {
		var expires int64
		if ttl != 0 {
			expires = expireKeyForTest(t, db, "empty", ttl)
		}
		version, memory := watchKeyForTest(t, db, "empty"), db.usedMemory
		if _, err := db.IncrStringBytes([]byte("empty")); err == nil {
			t.Fatal("INCR accepted an existing empty string")
		}
		if _, err := db.IncrByFloatStringBytes([]byte("empty"), 1); err == nil {
			t.Fatal("INCRBYFLOAT accepted an existing empty string")
		}
		requireString(t, db, "empty", "")
		if got, ok := db.GetExpireTime("empty"); got != expires || !ok || db.KeyVersion("empty") != version || db.usedMemory != memory {
			t.Errorf("invalid update changed expiry, WATCH, or memory: expiry %d, exists %v", got, ok)
		}
	}

	if _, err := db.DecrByStringBytes([]byte("missing"), math.MinInt64); err == nil || db.Exists("missing") {
		t.Fatal("subtracting MinInt64 from a missing key did not leave the key absent")
	}
	if err := db.SetStringBytes([]byte("min"), []byte("-9223372036854775808")); err != nil {
		t.Fatal(err)
	}
	if got, err := db.DecrByStringBytes([]byte("min"), math.MinInt64); got != 0 || err != nil {
		t.Fatalf("MinInt64 minus MinInt64 = %d, %v", got, err)
	}
}

func TestStringNumberWALRollback(t *testing.T) {
	db, _ := persistentTestDB(t, 4096)
	const key = "counter"
	if err := db.SetStringBytes([]byte(key), []byte("9")); err != nil {
		t.Fatal(err)
	}
	expires := expireKeyForTest(t, db, key, time.Hour)
	version, memory := watchKeyForTest(t, db, key), db.usedMemory
	closeWALForTest(t, db)

	if got, err := db.IncrStringBytes([]byte(key)); got != 10 || err == nil {
		t.Errorf("INCR with closed WAL = %d, %v", got, err)
	}
	requireString(t, db, key, "9")
	if got, err := db.IncrByFloatStringBytes([]byte(key), 0.5); got != "9.5" || err == nil {
		t.Errorf("INCRBYFLOAT with closed WAL = %q, %v", got, err)
	}
	requireString(t, db, key, "9")
	if got, ok := db.GetExpireTime(key); got != expires || !ok || db.KeyVersion(key) != version || db.usedMemory != memory {
		t.Errorf("failed commits changed expiry, WATCH, or memory: expiry %d, exists %v", got, ok)
	}
}
