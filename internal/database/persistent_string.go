package database

import (
	"strings"
	"sync/atomic"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
	"github.com/TZJ-BYTE/Kerniva/internal/golog"
	"github.com/TZJ-BYTE/Kerniva/internal/writetrace"
)

// setPersistentString enters and returns with the lifecycle read lock and the
// stripe write lock held. The pending entry orders same-key operations while
// other keys in this stripe can proceed during the durable write.
// Returning handled=false asks the caller to recheck under operationMu.Lock.
func (db *Database) setPersistentString(key, value []byte, row *writetrace.Request) (handled bool, err error) {
	k := bytesToString(key)
	sh := db.getShard(k)
	sh.lock.RLock()
	previous := sh.data[k]
	sh.lock.RUnlock()
	var oldSize int64
	if previous == nil {
		// Go-log keeps all live keys resident, so an absent key is safe to insert.
		if db.config.GoLogGroupMax <= 1 {
			return false, nil
		}
	} else {
		if previous.ExpireTime != 0 {
			return false, nil
		}
		switch previous.Value.(type) {
		case *datastruct.String, *datastruct.BytesString:
		default:
			return false, nil
		}
		oldSize = int64(len(key)) + previous.ApproximateSize()
	}

	residentSize := int64(len(key)) + int64(len(value)) + 24
	// V3 strings contain a 22-byte header. Serialize starts with capacity 128
	// and may grow its buffer. Reserve a conservative bound before allocating.
	encodedBudget := max(int64(128), 2*(int64(len(value))+22))
	return db.commitPersistentValue(k, residentSize+encodedBudget, row, func() (*datastruct.DataValue, int64) {
		return &datastruct.DataValue{
			Value:          &datastruct.BytesString{Data: append([]byte(nil), value...)},
			LastAccessedAt: time.Now().UnixMilli(),
		}, residentSize - oldSize
	})
}

// commitPersistentValue reserves space before prepare builds the private value
// and reports its resident size delta. The caller holds operationMu for reading
// and the key stripe for writing. Only the stripe is released during I/O.
// A rejected reservation leaves the key untouched for an exclusive retry.
func (db *Database) commitPersistentValue(k string, reservation int64, row *writetrace.Request, prepare func() (*datastruct.DataValue, int64)) (bool, error) {
	for {
		used := atomic.LoadInt64(&db.usedMemory)
		if reservation > db.maxMemory-used {
			return false, nil
		}
		if atomic.CompareAndSwapInt64(&db.usedMemory, used, used+reservation) {
			break
		}
	}
	db.pendingMemory.Add(reservation)
	memoryDelta := -reservation
	stableKey := strings.Clone(k)
	index := getShardIndex(stableKey)
	var pendingDone chan struct{}
	defer func() {
		db.updateMemoryUsage(memoryDelta)
		db.pendingMemory.Add(-reservation)
		if pendingDone != nil {
			delete(db.pendingWrites[index], stableKey)
			close(pendingDone)
		}
	}()

	next, delta := prepare()
	encoded, err := next.Serialize()
	if err != nil {
		db.recordPersistenceError(err)
		return true, err
	}
	if db.pendingWrites[index] == nil {
		db.pendingWrites[index] = make(map[string]chan struct{})
	}
	pendingDone = make(chan struct{})
	db.pendingWrites[index][stableKey] = pendingDone
	lock := &db.hotLocks[index]
	lock.Unlock()
	err = db.writeBatchTraced([]golog.WriteOp{{Key: stringToBytesRO(stableKey), Value: encoded}}, row)
	lock.Lock()
	if err != nil {
		db.recordPersistenceError(err)
		return true, err
	}

	// Same-key waiters remain asleep until the value, WATCH version and budget are published
	// complete. The pending value was private throughout the durable write.
	sh := &db.shards[index]
	sh.lock.Lock()
	if sh.data == nil {
		sh.data = make(map[string]*datastruct.DataValue)
	}
	sh.data[stableKey] = next
	sh.lock.Unlock()
	memoryDelta += delta
	db.BumpKeyVersions(stableKey)
	return true, nil
}
