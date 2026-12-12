package database

import (
	"io"
	"slices"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestBatchStringReadSemantics(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()

	ttl := time.Now().Add(time.Minute).UnixMilli()
	for key, value := range map[string]*datastruct.DataValue{
		"plain":    {Value: &datastruct.String{Data: "text"}, ExpireTime: ttl},
		"wrong":    {Value: &datastruct.List{}},
		"expired":  {Value: &datastruct.String{Data: "old"}, ExpireTime: 1},
		"expired2": {Value: &datastruct.String{Data: "old"}, ExpireTime: 1},
	} {
		if err := db.Set(key, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.MSetStringBytes([][]byte{[]byte("empty"), {}, []byte("binary"), {0, 255}}); err != nil {
		t.Fatal(err)
	}

	keys := [][]byte{[]byte("binary"), []byte("missing"), []byte("empty"), []byte("expired"), []byte("plain"), []byte("binary")}
	want := []string{"\x00\xff", "", "", "", "text", "\x00\xff"}
	values, present, err := db.MGetStringCopies(keys)
	if err != nil || !slices.Equal(values, want) || !slices.Equal(present, []bool{true, false, true, false, true, true}) {
		t.Fatalf("strict MGET = %q %v %v", values, present, err)
	}
	if got, ok := db.GetExpireTime("plain"); !ok || got != ttl {
		t.Fatalf("live key expiry = %d %v, want %d true", got, ok, ttl)
	}
	if db.getShard("expired").data["expired"] != nil {
		t.Fatal("strict MGET retained an expired key")
	}
	keys = append(keys, []byte("wrong"), []byte("expired2"))
	lenient := db.MGetStrings(keys)
	if !slices.Equal(lenient, append(slices.Clone(want), "", "")) {
		t.Fatalf("lenient MGET = %q", lenient)
	}
	if db.getShard("expired2").data["expired2"] != nil {
		t.Fatal("lenient MGET retained an expired key after a wrong type")
	}
	if got, ok, err := db.MGetStringCopies(keys); got != nil || ok != nil || err == nil ||
		err.Error() != "WRONGTYPE Operation against a key holding the wrong kind of value" {
		t.Fatalf("strict MGET with a wrong type = %q %v %v", got, ok, err)
	}
	if err := db.MSetStringBytes([][]byte{[]byte("binary"), {1, 2}}); err != nil {
		t.Fatal(err)
	}
	for _, read := range [][]string{values, lenient} {
		if read[0] != want[0] || read[5] != want[5] {
			t.Fatalf("returned string was changed by an in-place overwrite: %q", read)
		}
	}
}

func TestCopyStringToOwnsDestination(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	key := []byte("key")
	if found, err := db.CopyStringTo(key, nil); found || err != nil {
		t.Fatalf("missing key = %t, %v", found, err)
	}
	if err := db.SetStringBytes(key, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if found, err := db.CopyStringTo(key, func(int) []byte { return key[:2] }); !found || err != io.ErrShortBuffer {
		t.Fatalf("short destination = %t, %v", found, err)
	}
	// Overwriting the input buffer must not change the stripe to unlock.
	key = []byte("key")
	found, err := db.CopyStringTo(key, func(n int) []byte { return key[:n] })
	if !found || err != nil || string(key) != "new" {
		t.Fatalf("copy to input = %q, %t, %v", key, found, err)
	}
	clear(key)
	requireString(t, db, "key", "new")
}
