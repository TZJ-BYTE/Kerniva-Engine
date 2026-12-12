package database

import (
	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
	"github.com/TZJ-BYTE/Kerniva/internal/golog"
)

func (db *Database) hasPersistence() bool {
	return db != nil && db.goLog != nil
}

func (db *Database) persistenceReset() error {
	if !db.hasPersistence() {
		return nil
	}
	return db.goLog.Reset()
}

func (db *Database) persistenceClose() error {
	if !db.hasPersistence() {
		return nil
	}
	return db.goLog.Close()
}

func (db *Database) persistenceStats() map[string]interface{} {
	if !db.hasPersistence() {
		return map[string]interface{}{}
	}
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
}

func (db *Database) persistencePut(key string, value []byte) error {
	if !db.hasPersistence() {
		return nil
	}
	if db.mutation != nil {
		db.mutation.writes[key] = golog.WriteOp{Key: []byte(key), Value: value}
		return nil
	}
	return db.goLog.Put(stringToBytesRO(key), value)
}

func (db *Database) persistenceDelete(key string) error {
	if !db.hasPersistence() {
		return nil
	}
	if db.mutation != nil {
		db.mutation.writes[key] = golog.WriteOp{Key: []byte(key), Delete: true}
		return nil
	}
	return db.goLog.Delete(stringToBytesRO(key))
}

// persistValue queues the updated value (or a deletion) in the current
// mutation. Callers that also need a WATCH notification use recordChange.
func (db *Database) persistValue(key string, value *datastruct.DataValue) error {
	if !db.hasPersistence() {
		return nil
	}
	if value == nil {
		return db.persistenceDelete(key)
	}
	data, err := value.Serialize()
	if err != nil {
		db.recordPersistenceError(err)
		return err
	}
	return db.persistencePut(key, data)
}

// The caller holds the operation lock and has captured the original key via
// getShard. finishMutation accounts for memory and publishes versions on success.
func (db *Database) recordChange(key string, value *datastruct.DataValue) error {
	if err := db.persistValue(key, value); err != nil {
		return err
	}
	db.BumpKeyVersions(key)
	return nil
}
