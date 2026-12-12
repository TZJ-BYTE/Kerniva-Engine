package server

import (
	"strings"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/database"
)

func TestObserverCommandsCanRunAlongsideOrdinaryWrite(t *testing.T) {
	manager := newExecutionTestManager(t)
	connection := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
	// Ordinary SET holds the shared execution gate through durable commit.
	database.LockSharedExecution(manager.GetDefaultDB())
	finished := make(chan string, 1)
	go func() {
		if reply := dispatchTestCommand(connection, manager, "SELECT", "1"); reply != "+OK\r\n" {
			finished <- reply
			return
		}
		finished <- dispatchTestCommand(connection, manager, "INFO")
	}()
	select {
	case reply := <-finished:
		database.UnlockSharedExecution(manager.GetDefaultDB())
		if !strings.Contains(reply, "\ndb_id:1\n") {
			t.Fatalf("observer did not report the selected database: %q", reply)
		}
	case <-time.After(time.Second):
		database.UnlockSharedExecution(manager.GetDefaultDB())
		<-finished
		t.Fatal("observer waited for an unrelated ordinary write")
	}
}

func TestSlowHandlerAllowsIndependentGet(t *testing.T) {
	for _, tc := range []struct {
		command string
		args    [][]byte
	}{
		{"INFO", nil},
		{"HSET", [][]byte{[]byte("hash"), []byte("field"), []byte("value")}},
		{"HSET", [][]byte{[]byte("hash"), []byte("a"), []byte("1"), []byte("b"), []byte("2")}},
		{"HGET", [][]byte{[]byte("hash"), []byte("field")}},
	} {
		name := tc.command
		if tc.command == "HSET" && len(tc.args) > 3 {
			name += "-multi"
		}
		t.Run(name, func(t *testing.T) {
			manager := newExecutionTestManager(t)
			writer := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
			peer := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
			dispatchTestCommand(peer, manager, "SELECT", "1")
			dispatchTestCommand(peer, manager, "SET", "witness", "value")

			// Hold just the handler. A pending write or a read waiting for it
			// must not take the whole manager's gate exclusively.
			barrier := executionBarrierCommand{make(chan struct{}, 1), make(chan struct{})}
			registry := command.NewCommandRegistry()
			registry.Register(tc.command, barrier)
			done := make(chan struct{})
			go func() {
				dispatchCommand(nil, writer, manager, registry, tc.command, tc.args)
				close(done)
			}()
			defer func() {
				close(barrier.resume)
				<-done
			}()
			select {
			case <-barrier.entered:
			case <-done:
				t.Fatal("handler did not reach the barrier")
			case <-time.After(time.Second):
				t.Fatal("handler did not start")
			}
			read := make(chan string, 1)
			go func() { read <- dispatchTestCommand(peer, manager, "GET", "witness") }()
			select {
			case reply := <-read:
				if reply != "$5\r\nvalue\r\n" {
					t.Fatalf("GET returned %q", reply)
				}
			case <-time.After(time.Second):
				t.Fatalf("DB 1 GET waited for DB 0 %s", tc.command)
			}
		})
	}
}

func TestHashWatchAndQueue(t *testing.T) {
	manager := newExecutionTestManager(t)
	a := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
	b := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
	call := func(c *ConnectionContext, want, cmd string, args ...string) {
		t.Helper()
		if got := dispatchTestCommand(c, manager, cmd, args...); got != want {
			t.Fatalf("%s %q = %q, want %q", cmd, args, got, want)
		}
	}
	call(a, "+OK\r\n", "WATCH", "hash")
	call(a, "+OK\r\n", "MULTI")
	call(a, "+QUEUED\r\n", "HSET", "hash", "f", "stale")
	call(b, "$-1\r\n", "HGET", "hash", "f")
	call(b, ":1\r\n", "HSET", "hash", "f", "live")
	call(a, "*-1\r\n", "EXEC")
	call(a, "+OK\r\n", "WATCH", "hash")
	call(b, ":1\r\n", "HSET", "other", "f", "unrelated")
	call(a, "+OK\r\n", "MULTI")
	call(a, "+QUEUED\r\n", "HGET", "hash", "f")
	call(a, "+QUEUED\r\n", "HSET", "hash", "f", "final")
	call(a, "*2\r\n$4\r\nlive\r\n:0\r\n", "EXEC")
	call(b, "$5\r\nfinal\r\n", "HGET", "hash", "f")
	call(a, "+OK\r\n", "WATCH", "hash")
	call(a, "+OK\r\n", "MULTI")
	call(a, "+QUEUED\r\n", "HSET", "hash", "f", "stale", "g", "stale")
	call(b, ":1\r\n", "HSET", "hash", "f", "changed", "g", "tmp", "g", "live")
	call(a, "*-1\r\n", "EXEC")
	call(b, "$4\r\nlive\r\n", "HGET", "hash", "g")
	call(a, "+OK\r\n", "MULTI")
	call(a, "+QUEUED\r\n", "HSET", "hash", "f", "final", "g", "final")
	call(b, "$7\r\nchanged\r\n", "HGET", "hash", "f")
	call(a, "*1\r\n:0\r\n", "EXEC")
	call(b, "$5\r\nfinal\r\n", "HGET", "hash", "g")
}
