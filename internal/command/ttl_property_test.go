package command_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/database"
)

func TestTTLOfLiveKeyNeverReportsMissing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := database.NewDatabase(0)
		defer db.Close()
		key := []byte("subsecond")
		args := [][]byte{key}
		if err := db.SetStringBytes(key, []byte("value")); err != nil {
			t.Fatal(err)
		}
		ttl, pttl := command.TtlCommand{}, command.PttlCommand{}
		if got := ttl.Execute(db, args).Value; got != int64(-1) {
			t.Fatalf("persistent key TTL = %v", got)
		}
		if got := pttl.Execute(db, args).Value; got != int64(-1) {
			t.Fatalf("persistent key PTTL = %v", got)
		}
		if !db.Expire(string(key), 1000) {
			t.Fatal("could not set expiry")
		}
		for remaining := int64(1000); remaining >= 0; remaining-- {
			if got := pttl.Execute(db, args).Value; got != remaining {
				t.Fatalf("remaining %d ms: PTTL = %v", remaining, got)
			}
			if got := ttl.Execute(db, args).Value; got != remaining/1000 {
				t.Fatalf("live key with %d ms remaining: TTL = %v", remaining, got)
			}
			time.Sleep(time.Millisecond)
		}
		if got := ttl.Execute(db, args).Value; got != int64(-2) {
			t.Fatalf("expired key TTL = %v", got)
		}
		if got := pttl.Execute(db, args).Value; got != int64(-2) {
			t.Fatalf("expired key PTTL = %v", got)
		}
	})
}
