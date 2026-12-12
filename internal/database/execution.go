package database

import (
	"sync"
	"sync/atomic"
)

// A manager's gate isolates compound commands across all its databases.
type executionGate struct {
	sync.RWMutex
	order uint64
}

// IDs impose a stable lock order when a snapshot spans separate instances.
var nextExecutionGateID atomic.Uint64

func (db *Database) executionGate() *executionGate {
	if db.manager != nil {
		return &db.manager.gate
	}
	return &db.gate
}

func LockExecution(db *Database)         { db.executionGate().Lock() }
func UnlockExecution(db *Database)       { db.executionGate().Unlock() }
func LockSharedExecution(db *Database)   { db.executionGate().RLock() }
func UnlockSharedExecution(db *Database) { db.executionGate().RUnlock() }

func (db *Database) ChangeChannel() <-chan struct{} {
	db.changeMu.Lock()
	defer db.changeMu.Unlock()
	if db.changeCh == nil {
		db.changeCh = make(chan struct{})
	}
	return db.changeCh
}

func (db *Database) notifyChange() {
	db.changeMu.Lock()
	if db.changeCh != nil {
		close(db.changeCh)
		db.changeCh = nil
	}
	db.changeMu.Unlock()
}
