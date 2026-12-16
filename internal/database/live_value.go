package database

import (
	"errors"
	"strings"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

var errWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

// borrowValue returns a read-only view under beginKeyRead or the exclusive
// operation lock. Do not retain it after unlocking or return its mutable storage.
func borrowValue[T any](db *Database, key string) (*T, error) {
	if db.closed {
		return nil, errDatabaseClosed
	}
	dv, exists := db.getLiveValue(key)
	if !exists {
		return nil, nil
	}
	value, ok := dv.Value.(*T)
	if !ok {
		return nil, errWrongType
	}
	return value, nil
}

// lockExisting loads a live value under an exclusive mutation. getLiveValue
// captures the original for rollback. The shard is locked only on a hit, and
// the caller must unlock it before recording the change.
func lockExisting[T any](db *Database, key string) (*shard, *datastruct.DataValue, *T, error) {
	dv, exists := db.getLiveValue(key)
	if !exists {
		return nil, nil, nil, nil
	}
	sh := &db.shards[getShardIndex(key)]
	sh.lock.Lock()
	if dv.IsExpired() {
		sh.lock.Unlock()
		return nil, nil, nil, nil
	}
	value, ok := dv.Value.(*T)
	if !ok || value == nil {
		sh.lock.Unlock()
		return nil, nil, nil, errWrongType
	}
	return sh, dv, value, nil
}

func (db *Database) getLiveValue(key string) (*datastruct.DataValue, bool) {
	if db == nil {
		return nil, false
	}

	sh := db.getShard(key)
	sh.lock.RLock()
	dv, exists := sh.data[key]
	sh.lock.RUnlock()
	if !exists || dv == nil {
		return nil, false
	}
	if !dv.IsExpired() {
		if strings.Contains(db.evictionPolicy, "lru") {
			sh.lock.Lock()
			dv.UpdateLastAccessed()
			sh.lock.Unlock()
		}
		return dv, true
	}

	sh.lock.Lock()
	cur := sh.data[key]
	if cur != nil && cur.IsExpired() {
		// A lazy expiry outside a mutation already holds operationMu
		// exclusively. Use the same rollback and read isolation as the
		// background cleaner, including deferring WATCH until commit.
		if db.hasPersistence() && db.mutation == nil {
			db.beginMutation()
			db.captureMemoryValue(key, sh)
			defer func() { _ = db.finishMutation(nil) }()
		}
		delete(sh.data, key)
		db.updateMemoryUsage(-int64(len(key)) - cur.ApproximateSize())
		sh.lock.Unlock()
		if err := db.persistenceDelete(key); err != nil {
			db.recordPersistenceError(err)
		}
		db.BumpKeyVersions(key)
		return nil, false
	}
	sh.lock.Unlock()

	if cur == nil {
		return nil, false
	}
	return cur, true
}

func dataTypeName(dv *datastruct.DataValue) string {
	if dv == nil {
		return "none"
	}

	switch dv.Value.(type) {
	case *datastruct.String, *datastruct.BytesString:
		return "string"
	case *datastruct.List:
		return "list"
	case *datastruct.Hash:
		return "hash"
	case *datastruct.Set:
		return "set"
	case *datastruct.ZSet:
		return "zset"
	case *datastruct.Stream:
		return "stream"
	default:
		return "none"
	}
}
