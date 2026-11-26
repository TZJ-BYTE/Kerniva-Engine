package database

import (
	"strings"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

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
