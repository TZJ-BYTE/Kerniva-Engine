package server

import (
	"strings"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/command"
)

func TestExecutionGateIsolatesManagers(t *testing.T) {
	first, second := newExecutionTestManager(t), newExecutionTestManager(t)
	a0 := NewConnectionContext(first.GetDefaultDB(), nil, nil)
	aOther, err := first.GetDBByIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	a1 := NewConnectionContext(aOther, nil, nil)
	b0 := NewConnectionContext(second.GetDefaultDB(), nil, nil)
	bWait := NewConnectionContext(second.GetDefaultDB(), nil, nil)
	t.Cleanup(bWait.Cancel)

	barrier := executionBarrierCommand{make(chan struct{}, 1), make(chan struct{})}
	released := false
	defer func() {
		if !released {
			close(barrier.resume)
		}
	}()
	registry := command.NewCommandRegistry()
	registry.Register("TEST-HOLD-GATE", barrier)
	dispatchCommand(nil, a0, first, registry, "MULTI", nil)
	dispatchCommand(nil, a0, first, registry, "TEST-HOLD-GATE", nil)
	aDone := make(chan struct{})
	go func() {
		dispatchCommand(nil, a0, first, registry, "EXEC", nil)
		close(aDone)
	}()
	t.Cleanup(func() {
		select {
		case <-aDone:
		case <-time.After(time.Second):
			t.Error("exclusive transaction did not finish")
		}
	})
	select {
	case <-barrier.entered:
	case <-time.After(time.Second):
		t.Fatal("transaction did not acquire gate")
	}

	sameManager := make(chan string, 1)
	go func() { sameManager <- dispatchTestCommand(a1, first, "GET", "missing") }()
	select {
	case <-sameManager:
		t.Fatal("another database of the same manager bypassed the transaction")
	case <-time.After(20 * time.Millisecond):
	}
	peer := make(chan string, 1)
	go func() {
		peer <- dispatchTestCommand(b0, second, "SET", "key", "value") +
			dispatchTestCommand(b0, second, "SELECT", "1") +
			dispatchTestCommand(b0, second, "EVAL", "return redis.call('SET', 'key', 'other-db')", "0") +
			dispatchTestCommand(b0, second, "GET", "key")
	}()
	select {
	case got := <-peer:
		if got != "+OK\r\n+OK\r\n+OK\r\n$8\r\nother-db\r\n" {
			t.Fatalf("second manager returned %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("second manager commands waited for the first transaction")
	}
	blocked := make(chan string, 1)
	go func() { blocked <- dispatchTestCommand(bWait, second, "BLPOP", "missing", "0") }()
	select {
	case <-bWait.waitStarted:
	case <-time.After(time.Second):
		t.Fatal("second manager blocking command could not register")
	}
	bWait.Cancel()
	select {
	case got := <-blocked:
		if !strings.Contains(got, "context canceled") {
			t.Fatalf("canceled command returned %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("blocking command did not cancel")
	}
	go func() { peer <- dispatchTestCommand(b0, second, "FLUSHALL") }()
	select {
	case got := <-peer:
		if got != "+OK\r\n" {
			t.Fatalf("second manager FLUSHALL returned %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("second manager retained its execution gate")
	}

	close(barrier.resume)
	released = true
	select {
	case got := <-sameManager:
		if got != "$-1\r\n" {
			t.Fatalf("same-manager read returned %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("same-manager read remained blocked after transaction")
	}
}
