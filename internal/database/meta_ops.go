package database

import (
	"errors"
	"math/rand"
	"strings"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
	"github.com/TZJ-BYTE/Kerniva/pkg/logger"
)

func (db *Database) getExpireTimeLocked(key string) (int64, bool) {
	dv, exists := db.getLiveValue(key)
	if !exists || dv == nil {
		return 0, false
	}
	return dv.ExpireTime, true
}

func (db *Database) Rename(oldKey, newKey string, nx bool) (_ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if oldKey == newKey {
		if nx {
			return false, nil
		}
		_, ok := db.getExpireTimeLocked(oldKey)
		if !ok {
			return false, errors.New("ERR no such key")
		}
		return true, nil
	}

	db.getLiveValue(oldKey)
	db.getLiveValue(newKey)

	shards := db.lockShardPair(oldKey, newKey)
	defer shards.unlock()
	now := time.Now().UnixMilli()

	oldVal, oldExists := shards.source.data[oldKey]
	if !oldExists || oldVal == nil || (oldVal.ExpireTime > 0 && now > oldVal.ExpireTime) {
		return false, errors.New("ERR no such key")
	}

	if nx {
		if nv, ok := shards.destination.data[newKey]; ok && nv != nil && !(nv.ExpireTime > 0 && now > nv.ExpireTime) {
			return false, nil
		}
	}

	if shards.destination.data == nil {
		shards.destination.data = make(map[string]*datastruct.DataValue)
	}

	delete(shards.source.data, oldKey)
	shards.destination.data[strings.Clone(newKey)] = oldVal

	if err := db.recordChange(oldKey, nil); err != nil {
		return false, err
	}
	if err := db.recordChange(newKey, oldVal); err != nil {
		return false, err
	}
	return true, nil
}

func relativeExpiry(now, ttl int64) (int64, error) {
	deadline, ok := checkedInteger(now, ttl, false)
	if !ok {
		return 0, errors.New("ERR value is not an integer or out of range")
	}
	return deadline, nil
}

func (db *Database) Persist(key string) (_ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	db.getLiveValue(key)

	sh := db.getShard(key)
	sh.lock.Lock()
	dv, exists := sh.data[key]
	if !exists || dv == nil || dv.IsExpired() {
		sh.lock.Unlock()
		return false, nil
	}
	if dv.ExpireTime == 0 {
		sh.lock.Unlock()
		return false, nil
	}

	dv.ExpireTime = 0
	dv.LastAccessedAt = time.Now().UnixMilli()

	sh.lock.Unlock()

	return true, db.recordChange(key, dv)
}

func (db *Database) TypeOf(key string) string {
	if db.lockOpen() != nil {
		return ""
	}
	defer db.operationMu.Unlock()

	dv, exists := db.getLiveValue(key)
	if !exists {
		return "none"
	}
	return dataTypeName(dv)
}

func (db *Database) expireAt(key string, expireAtMs int64) (bool, error) {
	if expireAtMs <= time.Now().UnixMilli() {
		return db.deleteWithErrorLocked(key)
	}
	db.getLiveValue(key)

	sh := db.getShard(key)
	sh.lock.Lock()
	dv, exists := sh.data[key]
	if !exists || dv == nil || dv.IsExpired() {
		sh.lock.Unlock()
		return false, nil
	}

	dv.ExpireTime = expireAtMs
	dv.LastAccessedAt = time.Now().UnixMilli()

	sh.lock.Unlock()

	return true, db.recordChange(key, dv)
}

func (db *Database) expireAtWithOption(key string, expireAtMs int64, option string) (bool, error) {
	if option == "" {
		return db.expireAt(key, expireAtMs)
	}

	db.getLiveValue(key)

	sh := db.getShard(key)
	sh.lock.Lock()
	dv, exists := sh.data[key]
	if !exists || dv == nil || dv.IsExpired() {
		sh.lock.Unlock()
		return false, nil
	}

	currentExpireAt := dv.ExpireTime
	switch strings.ToUpper(option) {
	case "NX":
		if currentExpireAt != 0 {
			sh.lock.Unlock()
			return false, nil
		}
	case "XX":
		if currentExpireAt == 0 {
			sh.lock.Unlock()
			return false, nil
		}
	case "GT":
		if currentExpireAt == 0 || expireAtMs <= currentExpireAt {
			sh.lock.Unlock()
			return false, nil
		}
	case "LT":
		if currentExpireAt != 0 && expireAtMs >= currentExpireAt {
			sh.lock.Unlock()
			return false, nil
		}
	default:
		sh.lock.Unlock()
		return false, errors.New("ERR syntax error")
	}
	sh.lock.Unlock()

	return db.expireAt(key, expireAtMs)
}

func (db *Database) DumpValue(key string) ([]byte, bool, error) {
	if err := db.lockOpen(); err != nil {
		return nil, false, err
	}
	defer db.operationMu.Unlock()

	dv, exists := db.getLiveValue(key)
	if !exists || dv == nil {
		return nil, false, nil
	}
	data, err := dv.Serialize()
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

func (db *Database) restoreSerializedValue(key string, payload []byte, ttlMs int64, replace, absolute bool) (err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	if absolute && ttlMs != 0 && ttlMs <= time.Now().UnixMilli() {
		return errors.New("ERR invalid expire time in 'restore' command")
	}
	if !replace && db.existsLocked(key) {
		return errors.New("BUSYKEY Target key name already exists.")
	}

	dv, err := datastruct.DeserializeDataValue(payload)
	if err != nil {
		return err
	}

	now := time.Now().UnixMilli()
	dv.LastAccessedAt = now
	if ttlMs > 0 && !absolute {
		ttlMs, err = relativeExpiry(now, ttlMs)
		if err != nil {
			return err
		}
	}
	if ttlMs >= 0 { // A negative TTL keeps the serialized deadline for COPY.
		dv.ExpireTime = ttlMs
	}

	return db.storeOwnedValue(key, dv)
}

func (db *Database) CopyKeyTo(target *Database, sourceKey, targetKey string, replace bool) (bool, error) {
	if db == nil || target == nil {
		return false, nil
	}

	data, exists, err := db.DumpValue(sourceKey)
	if err != nil || !exists {
		return false, err
	}

	if !replace && target.Exists(targetKey) {
		return false, nil
	}

	if err := target.RestoreSerializedValue(targetKey, data, -1, replace); err != nil {
		if err.Error() == "BUSYKEY Target key name already exists." {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (db *Database) Touch(key string) (_ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	db.getLiveValue(key)

	sh := db.getShard(key)
	sh.lock.Lock()
	dv, exists := sh.data[key]
	if !exists || dv == nil || dv.IsExpired() {
		sh.lock.Unlock()
		return false, nil
	}

	dv.LastAccessedAt = time.Now().UnixMilli()

	sh.lock.Unlock()

	return true, db.persistValue(key, dv)
}

func (db *Database) RandomKey() (string, bool) {
	if db.lockOpen() != nil {
		return "", false
	}
	defer db.operationMu.Unlock()

	keys := db.keysLocked()
	if len(keys) == 0 {
		return "", false
	}
	return keys[rand.Intn(len(keys))], true
}

func (db *Database) GetExpireTime(key string) (result0 int64, result1 bool) {
	if db.lockOpen() != nil {
		return
	}
	defer db.operationMu.Unlock()
	return db.getExpireTimeLocked(key)
}

func (db *Database) Expire(key string, milliseconds int64) bool {
	ok, err := db.ExpireWithOption(key, milliseconds, "")
	if err != nil && err != errDatabaseClosed {
		logger.Warn("Failed to set expire for key %s: %v", key, err)
	}
	return err == nil && ok
}

func (db *Database) ExpireWithOption(key string, milliseconds int64, option string) (ok bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	deadline, err := relativeExpiry(time.Now().UnixMilli(), milliseconds)
	if err != nil {
		return false, err
	}
	return db.expireAtWithOption(key, deadline, option)
}

func (db *Database) PExpireAt(key string, expireAtMs int64) (bool, error) {
	return db.PExpireAtWithOption(key, expireAtMs, "")
}

func (db *Database) PExpireAtWithOption(key string, expireAtMs int64, option string) (ok bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.expireAtWithOption(key, expireAtMs, option)
}

func (db *Database) RestoreSerializedValue(key string, payload []byte, ttlMs int64, replace bool) error {
	return db.restoreSerializedValue(key, payload, ttlMs, replace, false)
}

// RestoreSerializedValueAt preserves an absolute deadline across decoding and lock waits.
func (db *Database) RestoreSerializedValueAt(key string, payload []byte, deadline int64, replace bool) error {
	return db.restoreSerializedValue(key, payload, deadline, replace, true)
}
