package database

import "github.com/TZJ-BYTE/Kerniva/internal/rustengine"

func (db *Database) hasPersistence() bool {
	return db != nil && db.goLog != nil
}

func (db *Database) persistenceReset() error {
	switch {
	case db == nil:
		return nil
	case db.goLog != nil:
		return db.goLog.Reset()
	default:
		return nil
	}
}

func (db *Database) persistenceClose() error {
	switch {
	case db == nil:
		return nil
	case db.goLog != nil:
		return db.goLog.Close()
	default:
		return nil
	}
}

func (db *Database) persistenceStats() map[string]interface{} {
	switch {
	case db == nil:
		return map[string]interface{}{}
	case db.goLog != nil:
		stats := db.goLog.Stats()
		return map[string]interface{}{
			"last_sequence":      stats.LastSequence,
			"active_bytes":       stats.ActiveBytes,
			"sealed_segments":    stats.SealedSegments,
			"sealed_bytes":       stats.SealedBytes,
			"sync_count":         stats.SyncCount,
			"log_group_max":      max(1, db.config.GoLogGroupMax),
			"log_group_batches":  stats.GroupBatches,
			"log_group_requests": stats.GroupRequests,
			"log_fault":          stats.Fault,
		}
	default:
		return map[string]interface{}{}
	}
}

func (db *Database) persistencePut(key string, value []byte) error {
	if !db.hasPersistence() {
		return nil
	}
	if db.mutation != nil {
		db.mutation.writes[key] = rustengine.WriteOp{Key: []byte(key), Value: value}
		return nil
	}
	return db.goLog.Put(stringToBytesRO(key), value)
}

func (db *Database) persistenceDelete(key string) error {
	if !db.hasPersistence() {
		return nil
	}
	if db.mutation != nil {
		db.mutation.writes[key] = rustengine.WriteOp{Key: []byte(key), Delete: true}
		return nil
	}
	return db.goLog.Delete(stringToBytesRO(key))
}
