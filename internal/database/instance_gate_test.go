package database

import (
	"strconv"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/config"
	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestExecutionGateIsolatesSnapshotsAndExpiration(t *testing.T) {
	first := newGateTestManager(t, false)
	second := newGateTestManager(t, false)
	a, b := first.GetDefaultDB(), second.GetDefaultDB()
	deadline := time.Now().Add(time.Minute).UnixMilli()
	seedExpirationShards(t, a, deadline)
	seedExpirationShards(t, b, deadline)

	LockExecution(a)
	held := true
	defer func() {
		if held {
			UnlockExecution(a)
		}
	}()
	if scanned, expired := a.expireSample(deadline+1, 1); scanned != 0 || expired != 0 {
		t.Errorf("first instance expiration crossed the gate: %d, %d", scanned, expired)
	}
	if scanned, expired := b.expireSample(deadline+1, 1); scanned != 1 || expired != 1 {
		t.Errorf("second instance expiration was blocked: %d, %d", scanned, expired)
	}

	aSnapshot := startGateTestSnapshot(first.databases)
	select {
	case err := <-aSnapshot:
		t.Fatalf("first manager snapshot crossed the gate: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	waitGateTestResult(t, startGateTestSnapshot(second.databases), "second manager snapshot")
	UnlockExecution(a)
	held = false
	waitGateTestResult(t, aSnapshot, "first manager snapshot after releasing its gate")
}

func seedExpirationShards(t *testing.T, db *Database, deadline int64) {
	t.Helper()
	// Ensure one sample always finds a value, whichever shard is chosen.
	used := make([]bool, ShardCount)
	for i, count := 0, 0; count < ShardCount; i++ {
		key := strconv.Itoa(i)
		index := getShardIndex(key)
		if used[index] {
			continue
		}
		used[index] = true
		count++
		if err := db.Set(key, &datastruct.DataValue{Value: &datastruct.String{Data: "x"}, ExpireTime: deadline}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMixedSnapshotsTakeExecutionGatesInInstanceOrder(t *testing.T) {
	first := newGateTestManager(t, false)
	second := newGateTestManager(t, false)
	standalone := NewDatabase(2)
	t.Cleanup(func() { _ = standalone.Close() })
	a0, a1 := first.databases[0], first.databases[1]
	b0, b1 := second.databases[0], second.databases[1]
	waitGateTestResult(t, startGateTestSnapshot([]*Database{a0, a1, standalone}), "mixed snapshot with repeated manager")

	LockExecution(b0)
	// Input lists must both be in logical DB order, even though their gate
	// order is reversed. The first snapshot should acquire A before waiting on B.
	backward := startGateTestSnapshot([]*Database{b0, a1, standalone})
	deadline := time.Now().Add(time.Second)
	acquiredFirst := false
	for time.Now().Before(deadline) {
		if !a0.executionGate().TryLock() {
			acquiredFirst = true
			break
		}
		UnlockExecution(a0)
		time.Sleep(time.Millisecond)
	}
	forward := startGateTestSnapshot([]*Database{a0, b1, standalone})
	UnlockExecution(b0)
	if !acquiredFirst {
		t.Error("snapshot with B first in its database list did not take the earlier A execution gate first")
	}
	waitGateTestResult(t, backward, "snapshot with managers in B/A order")
	waitGateTestResult(t, forward, "snapshot with managers in A/B order")
}

func TestSnapshotManagersCloseIndependently(t *testing.T) {
	first := newGateTestManager(t, true)
	second := newGateTestManager(t, true)
	a := first.GetDefaultDB()
	LockExecution(a)
	defer func() {
		if a != nil {
			UnlockExecution(a)
		}
	}()
	aClosed, bClosed := make(chan error, 1), make(chan error, 1)
	go func() { aClosed <- first.Close() }()
	go func() { bClosed <- second.Close() }()
	waitGateTestResult(t, bClosed, "second manager shutdown")
	select {
	case err := <-aClosed:
		t.Fatalf("first manager shutdown missed the execution gate: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	UnlockExecution(a)
	a = nil
	waitGateTestResult(t, aClosed, "first manager shutdown")
}

func newGateTestManager(t *testing.T, snapshot bool) *DBManager {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.DBCount = 2
	cfg.PersistenceEnabled = snapshot
	cfg.DataDir = ""
	if snapshot {
		cfg.DataDir = t.TempDir()
		enabled, disabled := true, false
		cfg.SnapshotEnabled, cfg.GoLogEnabled = &enabled, &disabled
	}
	manager, err := NewDBManagerChecked(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = manager.Close() })
	return manager
}

func startGateTestSnapshot(dbs []*Database) <-chan error {
	result := make(chan error, 1)
	go func() {
		_, err := captureSnapshot(dbs, false)
		result <- err
	}()
	return result
}

func waitGateTestResult(t *testing.T, result <-chan error, description string) {
	t.Helper()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("%s: %v", description, err)
		}
	case <-time.After(time.Second):
		t.Fatalf("%s did not finish", description)
	}
}
