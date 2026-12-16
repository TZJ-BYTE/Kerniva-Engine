package database

import (
	"io"
	"sync"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

// A durable writer serializes mutations for the entire operation, but only
// needs to exclude pure point reads while changing resident data. Acquire the
// outer lock first: a writer waiting for a pending SET must not stop new reads.
// Memory-only databases keep their existing shared/exclusive lookup path.
type operationLock struct {
	sync.RWMutex
	resident *sync.RWMutex
}

func (m *operationLock) Lock() {
	m.RWMutex.Lock()
	if m.resident != nil {
		m.resident.Lock()
	}
}

func (m *operationLock) TryLock() bool {
	if !m.RWMutex.TryLock() {
		return false
	}
	if m.resident != nil && !m.resident.TryLock() {
		m.RWMutex.Unlock()
		return false
	}
	return true
}

func (m *operationLock) Unlock() {
	if m.resident != nil {
		m.resident.Unlock()
	}
	m.RWMutex.Unlock()
}

// readResident calls visit under the resident and stripe read locks. A miss
// is final because Go-log is fully resident. Never call getShard here: it
// would add a rollback entry to a frozen mutation. Only the writer can edit
// that map, and only while holding the resident lock exclusively.
func (db *Database) readResident(key string, visit func(*datastruct.DataValue)) bool {
	mu := db.operationMu.resident
	if mu == nil {
		return false
	}
	mu.RLock()
	defer mu.RUnlock()
	if db.closed {
		return false
	}
	if tx := db.mutation; tx != nil {
		if _, touched := tx.before[key]; touched {
			return false
		}
	}
	stripe := db.lockHotKey(key, false)
	defer stripe.RUnlock()
	sh := &db.shards[getShardIndex(key)]
	sh.lock.RLock()
	value := sh.data[key]
	sh.lock.RUnlock()
	// Sample the deadline once. Expired entries require a second lookup on
	// the normal path, which can perform a durable delete and notify WATCH.
	if value != nil && value.IsExpired() {
		return false
	}
	visit(value)
	return true
}

// HasResidentReads reports whether this database has noeviction Go-log storage.
func (db *Database) HasResidentReads() bool { return db.operationMu.resident != nil }

// TryCopyDuringExecution is for standalone GET and HGET when the shared
// execution lock is busy. As in CopyStringTo, reserve provides the entire
// destination without calling back into the database. Its bool must be true
// only when the response grew into a new buffer. If handled is false
// reserve was not called and the dispatcher must retry normally.
func (db *Database) TryCopyDuringExecution(key string, field *string, reserve func(int) ([]byte, bool)) (found, handled bool, err error) {
	g := db.executionGate()
	g.points.RLock()
	defer g.points.RUnlock()
	if keys, restricted := g.scope[db]; restricted {
		if _, blocked := keys[key]; blocked || keys == nil {
			return
		}
	}
	payload := func(n int) []byte {
		dst, grew := reserve(n)
		// Count only new payloads over 32 KiB so small point reads need
		// no shared atomic update. Headers, rounding and small allocations
		// stay charged. Reused capacity never adds credit.
		if g.replyBytes != nil && grew && n > 32<<10 && len(dst) >= n {
			g.replyBytes.Add(uint64(n))
		}
		return dst
	}
	handled = db.readResident(key, func(v *datastruct.DataValue) {
		if field == nil {
			found, err = copyResidentString(v, payload)
			return
		}
		var value string
		value, found, err = residentHashField(v, *field)
		if found && copy(payload(len(value)), value) != len(value) {
			err = io.ErrShortBuffer
		}
	})
	return
}
