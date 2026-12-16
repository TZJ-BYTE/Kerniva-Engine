package database

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
	"github.com/TZJ-BYTE/Kerniva/internal/golog"
	"github.com/TZJ-BYTE/Kerniva/internal/writetrace"
)

var errDatabaseClosed = errors.New("database is closed")

// A nil stripe means the caller holds operationMu exclusively.
func (db *Database) beginKeyRead(key string) *sync.RWMutex {
	db.operationMu.RLock()
	lock := db.lockHotKey(key, strings.Contains(db.evictionPolicy, "lru"))
	if db.hasPersistence() {
		sh := db.getShard(key)
		sh.lock.RLock()
		value := sh.data[key]
		// Go-log keeps all live keys resident, so a missing key needs no disk lookup.
		// TTL values can cross their deadline after this check. Their normal
		// lookup may delete persistent state, so retain the exclusive path.
		canReadShared := value == nil || value.ExpireTime == 0
		sh.lock.RUnlock()
		if !canReadShared {
			db.endKeyOperation(lock, false)
			db.operationMu.Lock()
			return nil
		}
	}
	return lock
}

func (db *Database) beginSetOperation(key string) *sync.RWMutex {
	db.operationMu.RLock()
	if db.evictionPolicy != "noeviction" {
		db.operationMu.RUnlock()
		db.operationMu.Lock()
		return nil
	}
	return db.lockHotKey(key, true)
}

// The caller retains a lifecycle or resident read lock while waiting. The
// pending writer needs only this stripe to publish, so both locks can drain.
func (db *Database) lockHotKey(key string, exclusive bool) *sync.RWMutex {
	index := getShardIndex(key)
	lock := &db.hotLocks[index]
	for {
		if exclusive {
			lock.Lock()
		} else {
			lock.RLock()
		}
		done := db.pendingWrites[index][key]
		if done == nil {
			return lock
		}
		if exclusive {
			lock.Unlock()
		} else {
			lock.RUnlock()
		}
		<-done
	}
}

// The caller owns the key's hot lock. Reserve the complete size delta before
// publishing a value so simultaneous writes cannot exceed the memory budget.
func (db *Database) setMemoryString(key, value []byte) error {
	k := bytesToString(key)
	sh := db.getShard(k)
	sh.lock.Lock()
	defer sh.lock.Unlock()
	old := sh.data[k]
	delta := int64(len(value)) + 24
	if old == nil {
		delta += int64(len(k))
	} else {
		delta -= old.ApproximateSize()
	}
	for delta != 0 {
		used := atomic.LoadInt64(&db.usedMemory)
		if delta > 0 && delta > db.maxMemory-used {
			return fmt.Errorf("OOM command not allowed when used memory exceeds 'maxmemory'")
		}
		if atomic.CompareAndSwapInt64(&db.usedMemory, used, used+delta) {
			break
		}
	}
	sh.putString(k, old, value, 0, time.Now().UnixMilli())
	db.BumpKeyVersions(k)
	return nil
}

func (db *Database) endKeyOperation(lock *sync.RWMutex, write bool) {
	if lock == nil {
		db.operationMu.Unlock()
		return
	}
	if write || strings.Contains(db.evictionPolicy, "lru") {
		lock.Unlock()
	} else {
		lock.RUnlock()
	}
	db.operationMu.RUnlock()
}

type memoryBefore struct {
	value *datastruct.DataValue
	data  []byte
	size  int64
}

// A mutation owns operationMu exclusively. Durable operations are collected
// into one engine batch, and resident state is restored if the batch fails.
type mutationState struct {
	before     map[string]memoryBefore
	writes     map[string]golog.WriteOp
	versions   map[string]struct{}
	usedMemory int64
	err        error
	trace      *writetrace.Request
}

// lockOpen leaves the exclusive operation lock held only on success.
// Even read commands may expire keys. Key-local reads use beginKeyRead instead.
func (db *Database) lockOpen() error {
	db.operationMu.Lock()
	if db.closed {
		db.operationMu.Unlock()
		return errDatabaseClosed
	}
	return nil
}

// Keep this lock through commit or rollback. Callers must immediately defer
// unlockMutation(&err) with the named return error, so commit failures propagate.
func (db *Database) lockMutation() error {
	if err := db.lockOpen(); err != nil {
		return err
	}
	db.beginMutation()
	return nil
}

func (db *Database) unlockMutation(err *error) {
	defer db.operationMu.Unlock()
	*err = db.finishMutation(*err)
}

// tryUpdateResident is called under the exclusive operation lock. It cannot
// roll back. The callback must decline before changing data if the update
// can fail or exceed the available memory. Expiry and WAL use normal commits.
func (db *Database) tryUpdateResident(key string, apply func(*datastruct.DataValue, int64) (int64, bool)) bool {
	used := atomic.LoadInt64(&db.usedMemory)
	if db.hasPersistence() || used < 0 || used > db.maxMemory {
		return false
	}
	sh := db.getShard(key)
	sh.lock.Lock()
	dv := sh.data[key]
	if dv == nil || dv.ExpireTime != 0 {
		sh.lock.Unlock()
		return false
	}
	delta, ok := apply(dv, db.maxMemory-used)
	if ok {
		dv.UpdateLastAccessed()
		if delta != 0 {
			db.updateMemoryUsage(delta)
		}
	}
	sh.lock.Unlock()
	if ok {
		db.BumpKeyVersions(key)
	}
	return ok
}

func (db *Database) beginMutation() {
	db.mutation = &mutationState{
		before:     make(map[string]memoryBefore),
		versions:   make(map[string]struct{}),
		usedMemory: atomic.LoadInt64(&db.usedMemory),
	}
	if db.hasPersistence() {
		db.mutation.writes = make(map[string]golog.WriteOp)
	}
}

func (db *Database) captureMemoryValue(key string, sh *shard) {
	tx := db.mutation
	if _, captured := tx.before[key]; captured {
		return
	}
	previous := memoryBefore{value: sh.data[key]}
	if previous.value != nil {
		previous.size = int64(len(key)) + previous.value.ApproximateSize()
		var err error
		previous.data, err = previous.value.Serialize()
		if err != nil && tx.err == nil {
			tx.err = fmt.Errorf("capture key before mutation: %w", err)
		}
	}
	tx.before[key] = previous
}

func (db *Database) finishMutation(operationErr error) error {
	tx := db.mutation
	used := tx.usedMemory
	for key, previous := range tx.before {
		used -= previous.size
		if value := db.shards[getShardIndex(key)].data[key]; value != nil {
			used += int64(len(key)) + value.ApproximateSize()
		}
	}
	atomic.StoreInt64(&db.usedMemory, used)
	if operationErr == nil {
		operationErr = tx.err
	}
	if operationErr == nil && !db.evictIfNeeded() {
		operationErr = fmt.Errorf("OOM command not allowed when used memory exceeds 'maxmemory'")
	}
	if operationErr == nil && len(tx.writes) > 0 {
		operations := make([]golog.WriteOp, 0, len(tx.writes))
		for _, operation := range tx.writes {
			operations = append(operations, operation)
		}
		operationErr = db.commitFrozen(operations, tx.trace)
	}
	db.mutation = nil
	if operationErr != nil {
		for key, previous := range tx.before {
			sh := &db.shards[getShardIndex(key)]
			if previous.value == nil {
				delete(sh.data, key)
				continue
			}
			value, err := deserializeDataValue(previous.data)
			if err != nil {
				value = previous.value
			}
			if sh.data == nil {
				sh.data = make(map[string]*datastruct.DataValue)
			}
			sh.data[strings.Clone(key)] = value
		}
		atomic.StoreInt64(&db.usedMemory, tx.usedMemory)
		db.recordPersistenceError(operationErr)
		return operationErr
	}
	if len(tx.versions) > 0 {
		for key := range tx.versions {
			db.bumpKeyVersion(key)
		}
		db.notifyChange()
	}
	return nil
}

// The rollback set is complete, including any eviction, and all shard edits
// have stopped. Keep operationMu exclusive through publication or rollback.
// Only readResident can enter here and it skips every key in tx.before.
func (db *Database) commitFrozen(operations []golog.WriteOp, row *writetrace.Request) error {
	mu := db.operationMu.resident
	mu.Unlock()
	defer mu.Lock()
	return db.writeBatchTraced(operations, row)
}

func (db *Database) writeBatchTraced(operations []golog.WriteOp, row *writetrace.Request) error {
	if row != nil && db.goLog != nil {
		return db.goLog.WriteBatchTraced(operations, row)
	}
	return db.writeBatch(operations)
}

func (db *Database) cloneValue(value *datastruct.DataValue) *datastruct.DataValue {
	if value == nil {
		return nil
	}
	data, err := value.Serialize()
	if err != nil {
		db.recordPersistenceError(err)
		return nil
	}
	copy, err := deserializeDataValue(data)
	if err != nil {
		db.recordPersistenceError(err)
		return nil
	}
	return copy
}
