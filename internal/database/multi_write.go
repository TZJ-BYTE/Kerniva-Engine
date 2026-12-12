package database

import "fmt"

func (db *Database) HSetMany(key string, fields, values []string) (int64, error) {
	if len(fields) != len(values) || len(fields) == 0 {
		return 0, fmt.Errorf("ERR wrong number of arguments for 'hset' command")
	}
	return db.hSetFields(key, fields, values, true)
}

func (db *Database) DeleteManyWithError(keys []string) (deleted int64, err error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	if db.closed {
		return 0, errDatabaseClosed
	}
	db.beginMutation()
	defer func() {
		err = db.finishMutation(err)
		if err != nil {
			deleted = 0
		}
	}()
	for _, key := range keys {
		existed, deleteErr := db.deleteWithErrorLocked(key)
		if deleteErr != nil {
			return 0, deleteErr
		}
		if existed {
			deleted++
		}
	}
	return
}
