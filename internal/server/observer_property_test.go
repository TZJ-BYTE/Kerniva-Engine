package server

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
)

// Observer replies must preserve their connection-local semantics while an
// ordinary write holds the execution gate (b7d5bf6, bf6da5f, 538be84).
func TestPropertyObserverRepliesDuringWrite(t *testing.T) {
	manager := newExecutionTestManager(t)
	random := rand.New(rand.NewSource(817))
	for trial := range 16 {
		peer := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
		hub := NewPubSubHub()
		subscriber := NewConnectionContext(manager.GetDefaultDB(), hub, nil)
		hub.Subscribe(subscriber, [][]byte{[]byte("real subscription")})
		t.Cleanup(func() { hub.CleanupConnection(subscriber) })

		destination := random.Intn(2)
		payload := strings.Repeat("界", random.Intn(30))
		bulk := fmt.Sprintf("$%d\r\n%s\r\n", len(payload), payload)
		operations := []func() error{
			func() error {
				return compareObserverReply(dispatchTestCommand(peer, manager, "PING", payload), bulk)
			},
			func() error {
				return compareObserverReply(dispatchTestCommand(subscriber, manager, "PING", payload), "*2\r\n$4\r\npong\r\n"+bulk)
			},
			func() error {
				return compareObserverReply(dispatchTestCommand(subscriber, manager, "PING"), "*2\r\n$4\r\npong\r\n$0\r\n\r\n")
			},
			func() error {
				if err := compareObserverReply(dispatchTestCommand(peer, manager, "SELECT", fmt.Sprint(destination)), "+OK\r\n"); err != nil {
					return err
				}
				info := dispatchTestCommand(peer, manager, "INFO")
				if !strings.Contains(info, fmt.Sprintf("\ndb_id:%d\n", destination)) {
					return fmt.Errorf("INFO does not report DB %d: %q", destination, info)
				}
				return nil
			},
		}
		order := random.Perm(len(operations))
		done := make(chan error, 1)
		database.LockSharedExecution(manager.GetDefaultDB())
		go func() {
			for _, index := range order {
				if err := operations[index](); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		deadline := time.NewTimer(time.Second)
		select {
		case err := <-done:
			database.UnlockSharedExecution(manager.GetDefaultDB())
			deadline.Stop()
			if err != nil {
				t.Fatalf("trial %d, command order %v: %v", trial, order, err)
			}
		case <-deadline.C:
			database.UnlockSharedExecution(manager.GetDefaultDB())
			<-done
			t.Fatalf("trial %d, command order %v blocked behind the ordinary write", trial, order)
		}
	}
}

func compareObserverReply(got, want string) error {
	if got != want {
		return fmt.Errorf("observer reply = %q, want %q", got, want)
	}
	return nil
}
