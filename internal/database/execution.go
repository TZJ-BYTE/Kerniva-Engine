package database

import (
	"sync"
	"sync/atomic"
)

// A manager's gate isolates compound commands across all its databases.
type executionGate struct {
	sync.RWMutex
	order uint64

	// A queued exclusive command must not block pure reads during an
	// unrelated durable write. points protects the scope of the active
	// command. Writers acquire it after the outer lock. Point readers
	// can take it alone, including while an outer writer is queued.
	points sync.RWMutex
	scope  ReadExclusions
	// Only set during a known call from a single running Lua script.
	replyBytes *atomic.Uint64
}

// ReadExclusions maps each affected database to its protected keys.
// A present nil set protects that entire database (FLUSHDB).
type ReadExclusions map[*Database]map[string]struct{}

func (e ReadExclusions) Add(db *Database, key string) {
	keys, exists := e[db]
	if !exists {
		keys = make(map[string]struct{})
		e[db] = keys
	}
	if keys != nil {
		keys[key] = struct{}{}
	}
}

// IDs impose a stable lock order when a snapshot spans separate instances.
var nextExecutionGateID atomic.Uint64

func (db *Database) executionGate() *executionGate {
	if db.manager != nil {
		return &db.manager.gate
	}
	return &db.gate
}

func LockExecution(db *Database) {
	g := db.executionGate()
	g.Lock()
	if db.hasPersistence() {
		g.points.Lock()
	}
}

// AllowIndependentReads runs under LockExecution and admits only pure reads.
// Leave keys unchanged until EndIndependentReads or UnlockExecution.
func AllowIndependentReads(db *Database, keys ReadExclusions) {
	AllowScriptReads(db, keys, nil)
}

// AllowScriptReads additionally accounts for independent response allocations
// while a script is inside a database command. EndIndependentReads drains
// these readers before the script resumes sampling its allocation budget.
func AllowScriptReads(db *Database, keys ReadExclusions, replyBytes *atomic.Uint64) {
	if keys == nil {
		return
	}
	g := db.executionGate()
	g.scope = keys
	g.replyBytes = replyBytes
	g.points.Unlock()
}

// EndIndependentReads drains readers before a script can choose its next
// key. A nil result means this command is already fully exclusive.
func EndIndependentReads(db *Database) ReadExclusions {
	g := db.executionGate()
	exclusions := g.scope
	if exclusions == nil {
		return nil
	}
	g.points.Lock()
	g.scope = nil
	g.replyBytes = nil
	return exclusions
}

func UnlockExecution(db *Database) {
	g := db.executionGate()
	if db.hasPersistence() {
		EndIndependentReads(db)
		g.points.Unlock()
	}
	g.Unlock()
}

func TryLockSharedExecution(db *Database) bool { return db.executionGate().TryRLock() }
func LockSharedExecution(db *Database)         { db.executionGate().RLock() }
func UnlockSharedExecution(db *Database)       { db.executionGate().RUnlock() }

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
