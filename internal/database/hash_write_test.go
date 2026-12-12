package database

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestHashWriteModel(t *testing.T) {
	t.Run("resident", func(t *testing.T) { testHashWriteModel(t, false) })
	t.Run("with-expiry", func(t *testing.T) { testHashWriteModel(t, true) })
}

func testHashWriteModel(t *testing.T, expires bool) {
	db := NewDatabase(0)
	defer db.Close()

	const key = "hash\x00"
	fields := []string{"", "ascii", "\x00\xff", "other"}
	values := []string{"", "\xff\x00", "longer payload"}
	model := make(map[string]string)
	rng := rand.New(rand.NewPCG(15, 23))
	version := watchKeyForTest(t, db, key)
	var expiration int64
	if expires {
		expiration = time.Now().Add(time.Hour).UnixMilli()
	}

	for step := range 100 {
		n := 1 + rng.IntN(8)
		batchFields := make([]string, n)
		batchValues := make([]string, n)
		for i := range n {
			batchFields[i] = fields[rng.IntN(len(fields))]
			batchValues[i] = values[rng.IntN(len(values))]
		}

		expected := int64(0)
		var created int64
		var err error
		switch step % 4 {
		case 0:
			created, err = db.HSetMany(key, batchFields, batchValues)
		case 1:
			err = db.HMSet(key, batchFields, batchValues)
		case 2:
			batchFields, batchValues = batchFields[:1], batchValues[:1]
			created, err = db.HSet(key, batchFields[0], batchValues[0])
		case 3:
			batchFields, batchValues = batchFields[:1], batchValues[:1]
			created, err = db.HSetNX(key, batchFields[0], batchValues[0])
		}

		for i, field := range batchFields {
			_, exists := model[field]
			if !exists {
				expected++
			}
			if !(step%4 == 3 && exists) {
				model[field] = batchValues[i]
			}
		}
		if step%4 != 3 || expected != 0 {
			version++
		}
		if step%4 == 1 {
			expected = 0
		}
		if err != nil || created != expected || db.KeyVersion(key) != version {
			t.Fatalf("step %d: created=%d err=%v version=%d; want created=%d version=%d",
				step, created, err, db.KeyVersion(key), expected, version)
		}
		got, exists, err := db.HMGetWithExists(key, fields)
		if err != nil {
			t.Fatal(err)
		}
		memory := int64(len(key) + 24)
		for i, field := range fields {
			want, present := model[field]
			if got[i] != want || exists[i] != present {
				t.Fatalf("step %d: field %q = %q, %v; want %q, %v", step, field, got[i], exists[i], want, present)
			}
			if present {
				memory += int64(len(field) + len(want) + 32)
			}
		}
		if db.usedMemory != memory {
			t.Fatalf("step %d: memory=%d; want %d", step, db.usedMemory, memory)
		}
		if step == 0 && expires {
			if ok, err := db.PExpireAt(key, expiration); !ok || err != nil {
				t.Fatalf("PEXPIREAT = %v, %v", ok, err)
			}
			version = db.KeyVersion(key)
		}
		if got, ok := db.GetExpireTime(key); !ok || got != expiration {
			t.Fatalf("step %d: expire time = %d, %v; want %d", step, got, ok, expiration)
		}
	}
}

func TestHashIncrementBoundaries(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	for _, key := range []string{"resident", "expiring"} {
		if _, err := db.HSet(key, "first", "0"); err != nil {
			t.Fatal(err)
		}
		var expiry int64
		if key == "expiring" {
			expiry = expireKeyForTest(t, db, key, time.Hour)
		}
		for _, tc := range []struct {
			old  string
			step int64
		}{{"9223372036854775807", 1}, {"-9223372036854775808", -1}, {"", 2}} {
			if _, err := db.HSet(key, "n", tc.old); err != nil {
				t.Fatal(err)
			}
			version, memory := watchKeyForTest(t, db, key), db.usedMemory
			_, err := db.HIncrBy(key, "n", tc.step)
			got, ok, readErr := db.HGet(key, "n")
			if err == nil || got != tc.old || !ok || readErr != nil || db.KeyVersion(key) != version || db.usedMemory != memory {
				t.Errorf("%s HINCRBY %q + %d: got %q, err %v", key, tc.old, tc.step, got, err)
			}
			db.UnwatchKeyVersion(key)
		}
		maximum := strconv.FormatFloat(math.MaxFloat64, 'g', -1, 64)
		if _, err := db.HSet(key, "f", maximum); err != nil {
			t.Fatal(err)
		}
		version, memory := watchKeyForTest(t, db, key), db.usedMemory
		for _, delta := range []float64{math.MaxFloat64, math.NaN(), math.Inf(1), math.Inf(-1)} {
			if _, err := db.HIncrByFloat(key, "f", delta); err == nil {
				t.Errorf("%s accepted invalid floating-point increment %v", key, delta)
			}
		}
		if got, _, err := db.HGet(key, "f"); err != nil || got != maximum || db.KeyVersion(key) != version || db.usedMemory != memory {
			t.Errorf("%s failed HINCRBYFLOAT changed field, version or memory", key)
		}
		if got, err := db.HIncrBy(key, "count", math.MinInt64); got != math.MinInt64 || err != nil {
			t.Fatal(got, err)
		}
		if got, err := db.HIncrByFloat(key, "first", 1.25); got != 1.25 || err != nil || db.KeyVersion(key) != version+2 {
			t.Fatal(got, err)
		}
		db.UnwatchKeyVersion(key)
		if got, ok := db.GetExpireTime(key); !ok || got != expiry {
			t.Fatalf("%s expiry = %d, %v", key, got, ok)
		}
	}
	if _, err := db.HIncrByFloat("missing", "x", math.NaN()); err == nil || db.Exists("missing") {
		t.Error("invalid increment created missing hash")
	}
}

func TestHashWriteValidationAndEviction(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	if _, err := db.HSetMany("key", nil, nil); err == nil || !strings.Contains(err.Error(), "'hset'") {
		t.Fatalf("empty HSET: %v", err)
	}
	if err := db.HMSet("key", []string{"field"}, nil); err == nil || !strings.Contains(err.Error(), "'hmset'") {
		t.Fatalf("mismatched HMSET: %v", err)
	}
	if err := db.HMSet("key", nil, nil); err != nil || db.Exists("key") {
		t.Fatalf("empty HMSET: exists=%v, err=%v", db.Exists("key"), err)
	}
	if err := db.SetStringBytes([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	db.maxMemory = 0
	if err := db.HMSet("key", nil, nil); err == nil || !strings.HasPrefix(err.Error(), "OOM") {
		t.Fatalf("empty HMSET with exhausted budget: %v", err)
	}
	if _, err := db.HSetMany("key", []string{"field"}, []string{"value"}); err == nil || !strings.HasPrefix(err.Error(), "WRONGTYPE") {
		t.Fatalf("HSET with wrong type and exhausted budget: %v", err)
	}
	db.maxMemory = 4096
	if err := db.Set("key", &datastruct.DataValue{
		Value:      &datastruct.Hash{Data: map[string]string{"field": "stale"}},
		ExpireTime: time.Now().Add(-time.Second).UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if created, err := db.HSetMany("key", []string{"field"}, []string{"fresh"}); err != nil || created != 1 {
		t.Fatalf("HSET on expired key: created=%d, err=%v", created, err)
	}
	if _, err := db.HSet("key", "old", strings.Repeat("x", 256)); err != nil {
		t.Fatal(err)
	}
	db.evictionPolicy = "allkeys-random"
	db.maxMemory = 128
	if created, err := db.HSetMany("key", []string{"old", "new", "old"}, []string{"a", "b", "c"}); err != nil || created != 1 {
		t.Fatalf("HSET with target eviction: created=%d, err=%v", created, err)
	}
	if got, found, err := db.HGet("key", "old"); err != nil || !found || got != "c" {
		t.Fatalf("HGET after target eviction = %q, %v, %v", got, found, err)
	}
}

func TestHashWriteFailedCommit(t *testing.T) {
	t.Run("resident", func(t *testing.T) { testHashWriteFailedCommit(t, false) })
	t.Run("with-expiry", func(t *testing.T) { testHashWriteFailedCommit(t, true) })
}

func testHashWriteFailedCommit(t *testing.T, expires bool) {
	db, _ := persistentTestDB(t, 4096)
	if _, err := db.HSet("key", "old", "initial"); err != nil {
		t.Fatal(err)
	}
	var expiration int64
	if expires {
		expiration = expireKeyForTest(t, db, "key", time.Hour)
	}
	version, memory := watchKeyForTest(t, db, "key"), db.usedMemory
	closeWALForTest(t, db)
	if created, err := db.HSetMany("key", []string{"old", "new"}, []string{"changed", "added"}); err == nil || created != 0 {
		t.Fatalf("failed HSET: created=%d err=%v", created, err)
	}
	if _, err := db.HIncrBy("key", "new", 1); err == nil {
		t.Fatal("HINCRBY succeeded with closed WAL")
	}
	if _, err := db.HIncrByFloat("key", "new", 1.5); err == nil {
		t.Fatal("HINCRBYFLOAT succeeded with closed WAL")
	}
	if got, found, err := db.HGet("key", "old"); err != nil || !found || got != "initial" {
		t.Fatalf("HGET after rollback = %q, %v, %v", got, found, err)
	}
	if _, found, err := db.HGet("key", "new"); err != nil || found {
		t.Fatalf("new field after rollback: found=%v, err=%v", found, err)
	}
	if got, ok := db.GetExpireTime("key"); !ok || got != expiration {
		t.Fatalf("expiration after rollback = %d, %v; want %d", got, ok, expiration)
	}
	if db.KeyVersion("key") != version || db.usedMemory != memory {
		t.Fatalf("after rollback version=%d memory=%d; want version=%d memory=%d",
			db.KeyVersion("key"), db.usedMemory, version, memory)
	}
}

func TestResidentHashWriteBudget(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	const key = "hash"
	if _, err := db.HSet(key, "old", "ab"); err != nil {
		t.Fatal(err)
	}
	initial := db.usedMemory
	version := watchKeyForTest(t, db, key)

	db.maxMemory = initial
	if created, err := db.HSet(key, "old", "cd"); err != nil || created != 0 {
		t.Fatalf("equal-size replacement at maxmemory = %d, %v", created, err)
	}
	notice := db.ChangeChannel()
	if created, err := db.HSetMany(key, []string{"old", "new"}, []string{"", "x"}); err == nil || !strings.HasPrefix(err.Error(), "OOM") || created != 0 {
		t.Fatalf("over-budget batch = %d, %v", created, err)
	}
	if db.usedMemory != initial || db.KeyVersion(key) != version+1 {
		t.Fatalf("rejected write changed memory or watched version: %d, %d", db.usedMemory, db.KeyVersion(key))
	}
	select {
	case <-notice:
		t.Fatal("rejected write notified waiters")
	default:
	}
	if got, found, err := db.HGet(key, "old"); err != nil || !found || got != "cd" {
		t.Fatalf("HGET after rejection = %q, %v, %v", got, found, err)
	}
	db.maxMemory = initial + int64(len("new")) + 32
	if created, err := db.HSetMany(key, []string{"new", "new"}, []string{strings.Repeat("x", 100), ""}); err != nil || created != 1 {
		t.Fatalf("duplicate batch with final value exactly at maxmemory = %d, %v", created, err)
	}
	if db.usedMemory != db.maxMemory || db.KeyVersion(key) != version+2 {
		t.Fatalf("accepted write memory/version = %d, %d", db.usedMemory, db.KeyVersion(key))
	}
	select {
	case <-notice:
	default:
		t.Fatal("accepted write did not notify waiters")
	}
}

func TestResidentHashWriteOwnsFieldsAndValues(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	if _, err := db.HSet("hash", "existing", "old"); err != nil {
		t.Fatal(err)
	}
	field, value := []byte("new field"), []byte("binary\x00\xff")
	if created, err := db.HSetMany("hash", []string{bytesToString(field)}, []string{bytesToString(value)}); created != 1 || err != nil {
		t.Fatalf("HSET = %d, %v", created, err)
	}
	clear(field)
	clear(value)
	if got, found, err := db.HGet("hash", "new field"); err != nil || !found || got != "binary\x00\xff" {
		t.Fatalf("HGET = %q, %v, %v", got, found, err)
	}
}

func BenchmarkHashUpdateLarge(b *testing.B) {
	for _, count := range []int{1, 8} {
		b.Run(fmt.Sprintf("fields=%d", count), func(b *testing.B) {
			db := NewDatabase(0)
			defer db.Close()
			hash := &datastruct.Hash{Data: make(map[string]string, 100_000)}
			fields, values := make([]string, count), make([]string, count)
			for i := range 100_000 {
				field := fmt.Sprintf("field%06d", i)
				hash.Data[field] = "value1"
				if i < count {
					fields[i], values[i] = field, "value2"
				}
			}
			if err := db.Set("key", &datastruct.DataValue{Value: hash}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if created, err := db.HSetMany("key", fields, values); created != 0 || err != nil {
					b.Fatalf("HSET = %d, %v", created, err)
				}
				next := "value1"
				if values[0] == next {
					next = "value2"
				}
				for i := range values {
					values[i] = next
				}
			}
		})
	}
}

func BenchmarkHashSetMany(b *testing.B) {
	for _, count := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("fields=%d", count), func(b *testing.B) {
			db := NewDatabase(0)
			defer db.Close()
			fields := make([]string, count)
			values := make([]string, count)
			for i := range fields {
				fields[i] = fmt.Sprintf("field%d", i)
				values[i] = "value"
			}
			if _, err := db.HSetMany("key", fields, values); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if created, err := db.HSetMany("key", fields, values); created != 0 || err != nil {
					b.Fatalf("created=%d err=%v", created, err)
				}
			}
		})
	}
}
