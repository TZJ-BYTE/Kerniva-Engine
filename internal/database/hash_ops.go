package database

import (
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
	"github.com/TZJ-BYTE/Kerniva/internal/writetrace"
)

func (db *Database) hSetFields(key string, fields, values []string, countBeforeEviction bool, row *writetrace.Request) (int64, error) {
	if db.hasPersistence() {
		created, handled, err := db.setPersistentHashFields(key, fields, values, row)
		if handled {
			if countBeforeEviction && err != nil {
				return 0, err
			}
			return created, err
		}
		// Recheck under the exclusive lock after dropping both shared-path locks.
	}
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()
	if row != nil {
		row.KeyLock = row.Stamp()
	}
	return db.hSetFieldsOperationLocked(key, fields, values, countBeforeEviction, row)
}

// setPersistentHashFields runs under the same key and lifecycle locks as SET.
// Only resident, non-expiring hashes qualify. Never mutate the published map.
func (db *Database) setPersistentHashFields(key string, fields, values []string, row *writetrace.Request) (int64, bool, error) {
	stripe := db.beginSetOperation(key)
	if row != nil {
		row.KeyLock = row.Stamp()
	}
	defer db.endKeyOperation(stripe, true)
	if stripe == nil {
		return 0, false, nil
	}
	if db.closed {
		return 0, true, errDatabaseClosed
	}
	sh := db.getShard(key)
	sh.lock.RLock()
	previous := sh.data[key]
	sh.lock.RUnlock()
	if previous == nil || previous.ExpireTime != 0 {
		return 0, false, nil
	}
	h, ok := previous.Value.(*datastruct.Hash)
	if !ok || h == nil {
		return 0, false, nil
	}
	// Bound the private map and twice its size for encoding before multiplying.
	// The per-field overhead covers V3 lengths and the sorted key slice.
	base := previous.ApproximateSize()
	growth, fits := hashWriteBound(fields, values, (db.maxMemory-int64(len(key)))/3-base)
	if !fits {
		return 0, false, nil
	}
	size := base + growth
	reservation := int64(len(key)) + size + max(int64(128), 2*size)
	var created int64
	handled, err := db.commitPersistentValue(key, reservation, row, func() (*datastruct.DataValue, int64) {
		next := &datastruct.Hash{Data: make(map[string]string, len(h.Data)+1)}
		maps.Copy(next.Data, h.Data)
		var delta int64
		created, delta = writeHashFields(next, fields, values)
		return &datastruct.DataValue{Value: next, LastAccessedAt: time.Now().UnixMilli()}, delta
	})
	return created, handled, err
}

func (db *Database) hSetFieldsOperationLocked(key string, fields, values []string, countBeforeEviction bool, row *writetrace.Request) (created int64, err error) {
	if db.tryUpdateResident(key, func(dv *datastruct.DataValue, room int64) (int64, bool) {
		h, ok := dv.Value.(*datastruct.Hash)
		if !ok || h == nil || !hashWriteFits(h, fields, values, room) {
			return 0, false
		}
		var delta int64
		created, delta = writeHashFields(h, fields, values)
		return delta, true
	}) {
		return created, nil
	}
	db.beginMutation()
	db.mutation.trace = row
	defer func() {
		err = db.finishMutation(err)
		if countBeforeEviction && err != nil {
			created = 0
		}
	}()
	return db.hSetFieldsLocked(key, fields, values, countBeforeEviction)
}

func hashWriteFits(h *datastruct.Hash, fields, values []string, room int64) bool {
	_, fits := hashWriteBound(fields, values, room)
	if fits || len(fields) != 1 {
		return fits
	}
	// An in-place replacement only needs room for its net growth.
	old, found := h.Data[fields[0]]
	return found && int64(len(values[0]))-int64(len(old)) <= room
}

// Charge each occurrence as new, including duplicates. Only add lengths
// after checking the remaining budget so an oversized batch cannot overflow.
func hashWriteBound(fields, values []string, budget int64) (int64, bool) {
	room := budget
	for i, field := range fields {
		fieldBytes, valueBytes := int64(len(field)), int64(len(values[i]))
		if fieldBytes > room || valueBytes > room-fieldBytes-datastruct.HashFieldOverhead {
			return 0, false
		}
		room -= fieldBytes + valueBytes + datastruct.HashFieldOverhead
	}
	return budget - room, true
}

func writeHashFields(h *datastruct.Hash, fields, values []string) (created, delta int64) {
	if h.Data == nil {
		h.Data = make(map[string]string)
	}
	for i, field := range fields {
		old, exists := h.Data[field]
		if !exists {
			created++
			delta += int64(len(field)) + datastruct.HashFieldOverhead
		}
		delta += int64(len(values[i])) - int64(len(old))
		h.Data[strings.Clone(field)] = strings.Clone(values[i])
	}
	return created, delta
}

func (db *Database) hSetFieldsLocked(key string, fields, values []string, countBeforeEviction bool) (int64, error) {
	return db.editHashLocked(key, countBeforeEviction, func(h *datastruct.Hash) (int64, error) {
		created, _ := writeHashFields(h, fields, values)
		return created, nil
	})
}

func (db *Database) editHashLocked(key string, countBeforeEviction bool, edit func(*datastruct.Hash) (int64, error)) (int64, error) {
	live, exists := db.getLiveValue(key)
	var originalHash *datastruct.Hash
	if countBeforeEviction && exists && !live.IsExpired() {
		var ok bool
		originalHash, ok = live.Value.(*datastruct.Hash)
		if !ok {
			return 0, errWrongType
		}
	}
	if err := db.checkMemoryLimit(); err != nil {
		return 0, err
	}

	sh := db.getShard(key)
	now := time.Now().UnixMilli()
	// Eviction can outlast the original TTL. Use the same instant as the
	// write, before rebuilding the hash can clear live.ExpireTime in place.
	if originalHash != nil && live.ExpireTime > 0 && now > live.ExpireTime {
		originalHash = nil
	}

	sh.lock.Lock()
	if sh.data == nil {
		sh.data = make(map[string]*datastruct.DataValue)
	}
	dv, exists := sh.data[key]
	if !exists {
		dv = &datastruct.DataValue{ExpireTime: 0, LastAccessedAt: now}
		sh.data[strings.Clone(key)] = dv
	}

	var h *datastruct.Hash
	if dv.Value == nil || (dv.ExpireTime > 0 && now > dv.ExpireTime) {
		h = &datastruct.Hash{}
		dv.Value = h
		dv.ExpireTime = 0
	} else {
		hv, ok := dv.Value.(*datastruct.Hash)
		if !ok {
			sh.lock.Unlock()
			return 0, errWrongType
		}
		h = hv
	}

	created, err := edit(h)
	if err != nil {
		sh.lock.Unlock()
		return 0, err
	}
	if originalHash != nil && originalHash != h {
		// HSetMany counts against the live hash before eviction. A replacement
		// hash contains only the distinct fields written by this command.
		for field := range h.Data {
			if _, exists := originalHash.Data[field]; exists {
				created--
			}
		}
	}
	dv.LastAccessedAt = now
	sh.lock.Unlock()

	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return created, nil
}

func (db *Database) hGetLocked(key, field string) (string, bool, error) {
	if db.closed {
		return "", false, errDatabaseClosed
	}
	value, _ := db.getLiveValue(key)
	return residentHashField(value, field)
}

func (db *Database) HMGetWithExists(key string, fields []string) ([]string, []bool, error) {
	if err := db.lockOpen(); err != nil {
		return nil, nil, err
	}
	defer db.operationMu.Unlock()

	h, err := borrowValue[datastruct.Hash](db, key)
	if err != nil {
		return nil, nil, err
	}
	out, found := make([]string, len(fields)), make([]bool, len(fields))
	if h != nil {
		for i, f := range fields {
			out[i], found[i] = h.Data[f]
		}
	}
	return out, found, nil
}

func (db *Database) HDel(key string, fields []string) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if len(fields) == 0 {
		return 0, nil
	}
	sh, dv, h, err := lockExisting[datastruct.Hash](db, key)
	if h == nil {
		return 0, err
	}
	var deleted int64

	if h.Data != nil {
		for _, f := range fields {
			if _, ok := h.Data[f]; ok {
				delete(h.Data, f)
				deleted++
			}
		}
	}
	if h.Size() == 0 {
		delete(sh.data, key)
		dv = nil
	} else {
		dv.UpdateLastAccessed()
	}
	sh.lock.Unlock()

	if deleted == 0 {
		// Persist access metadata without marking the key changed for WATCH.
		return 0, db.persistValue(key, dv)
	}
	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return deleted, nil
}

func (db *Database) HLen(key string) (int64, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()

	h, err := borrowValue[datastruct.Hash](db, key)
	if h == nil {
		return 0, err
	}
	return int64(len(h.Data)), nil
}

func (db *Database) hExistsLocked(key, field string) (bool, error) {
	_, ok, err := db.hGetLocked(key, field)
	return ok, err
}

func (db *Database) HSetNX(key, field, value string) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	exists, err := db.hExistsLocked(key, field)
	if err != nil {
		return 0, err
	}
	if exists {
		return 0, nil
	}
	return db.hSetFieldsLocked(key, []string{field}, []string{value}, false)
}

func (db *Database) HStrLen(key, field string) (int64, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()

	value, _, err := db.hGetLocked(key, field)
	return int64(len(value)), err
}

type hashEntry struct {
	field string
	value string
}

func (db *Database) hashEntries(key string, ordered bool) ([]hashEntry, error) {
	h, err := borrowValue[datastruct.Hash](db, key)
	if h == nil {
		return nil, err
	}
	out := make([]hashEntry, 0, len(h.Data))
	for field, value := range h.Data {
		out = append(out, hashEntry{field: field, value: value})
	}
	if ordered {
		sort.Slice(out, func(i, j int) bool { return out[i].field < out[j].field })
	}
	return out, nil
}

func (db *Database) HKeys(key string) ([]string, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	entries, err := db.hashEntries(key, true)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		out = append(out, entry.field)
	}
	return out, nil
}

func (db *Database) HVals(key string) ([]string, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	entries, err := db.hashEntries(key, true)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		out = append(out, entry.value)
	}
	return out, nil
}

func (db *Database) HGetAll(key string) ([]string, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	entries, err := db.hashEntries(key, true)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(entries)*2)
	for _, entry := range entries {
		out = append(out, entry.field, entry.value)
	}
	return out, nil
}

func (db *Database) HScan(key string, cursor int, pattern string, count int) (int, []string, error) {
	if err := db.lockOpen(); err != nil {
		return 0, nil, err
	}
	defer db.operationMu.Unlock()

	if count <= 0 {
		count = 10
	}

	entries, err := db.hashEntries(key, true)
	if err != nil {
		return 0, nil, err
	}
	if cursor < 0 || cursor >= len(entries) {
		return 0, []string{}, nil
	}

	out := make([]string, 0, min(count, len(entries)-cursor)*2)
	idx := cursor
	matched := 0
	for idx < len(entries) && matched < count {
		entry := entries[idx]
		ok := true
		if pattern != "*" {
			ok, err = path.Match(pattern, entry.field)
			if err != nil {
				return 0, nil, fmt.Errorf("ERR invalid pattern")
			}
		}
		if ok {
			out = append(out, entry.field, entry.value)
			matched++
		}
		idx++
	}

	if idx >= len(entries) {
		return 0, out, nil
	}
	return idx, out, nil
}

func (db *Database) HRandField(key string) (string, bool, error) {
	if err := db.lockOpen(); err != nil {
		return "", false, err
	}
	defer db.operationMu.Unlock()

	entries, err := db.hashEntries(key, false)
	if err != nil {
		return "", false, err
	}
	if len(entries) == 0 {
		return "", false, nil
	}
	return entries[rand.IntN(len(entries))].field, true, nil
}

func (db *Database) HRandFields(key string, count int, withValues bool) ([]string, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	entries, err := db.hashEntries(key, false)
	if err != nil {
		return nil, err
	}
	return sampleStrings(len(entries), count, withValues, func(out []string, i int) []string {
		out = append(out, entries[i].field)
		if withValues {
			out = append(out, entries[i].value)
		}
		return out
	})
}

func (db *Database) incrementHash(key, field string, next func(string, bool) (string, error)) (err error) {
	if err = db.lockOpen(); err != nil {
		return err
	}
	defer db.operationMu.Unlock()

	// Calculate from the field under the shard lock. The slow path must
	// recalculate after eviction, which can remove the hash itself.
	fields := []string{field}
	if db.tryUpdateResident(key, func(dv *datastruct.DataValue, room int64) (int64, bool) {
		h, ok := dv.Value.(*datastruct.Hash)
		if !ok || h == nil {
			return 0, false
		}
		old, found := h.Data[field]
		value, err := next(old, found)
		if err != nil || !hashWriteFits(h, fields, []string{value}, room) {
			return 0, false
		}
		_, delta := writeHashFields(h, fields, []string{value})
		return delta, true
	}) {
		return nil
	}
	db.beginMutation()
	defer func() { err = db.finishMutation(err) }()
	_, err = db.editHashLocked(key, false, func(h *datastruct.Hash) (int64, error) {
		old, found := h.Data[field]
		value, err := next(old, found)
		if err != nil {
			return 0, err
		}
		created, _ := writeHashFields(h, fields, []string{value})
		return created, nil
	})
	return err
}

func (db *Database) HSet(key, field, value string) (int64, error) {
	return db.hSetFields(key, []string{field}, []string{value}, false, nil)
}

func (db *Database) HMSet(key string, fields, values []string) error {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	if db.closed {
		return errDatabaseClosed
	}
	if len(fields) != len(values) || len(fields) == 0 {
		db.beginMutation()
		var err error
		if len(fields) != len(values) {
			err = fmt.Errorf("ERR wrong number of arguments for 'hmset' command")
		}
		return db.finishMutation(err)
	}
	_, err := db.hSetFieldsOperationLocked(key, fields, values, false, nil)
	return err
}

func (db *Database) HGet(key, field string) (string, bool, error) {
	var result string
	var found bool
	var readErr error
	if db.readResident(key, func(v *datastruct.DataValue) {
		result, found, readErr = residentHashField(v, field)
	}) {
		return result, found, readErr
	}
	stripe := db.beginKeyRead(key)
	defer db.endKeyOperation(stripe, false)
	return db.hGetLocked(key, field)
}

func residentHashField(value *datastruct.DataValue, field string) (string, bool, error) {
	if value == nil {
		return "", false, nil
	}
	h, ok := value.Value.(*datastruct.Hash)
	if !ok {
		return "", false, errWrongType
	}
	if h == nil {
		return "", false, nil
	}
	v, found := h.Data[field]
	return v, found, nil
}

func (db *Database) HExists(key, field string) (result0 bool, err error) {
	if err = db.lockOpen(); err != nil {
		return
	}
	defer db.operationMu.Unlock()
	return db.hExistsLocked(key, field)
}

func (db *Database) HIncrBy(key, field string, delta int64) (int64, error) {
	var out int64
	err := db.incrementHash(key, field, func(old string, found bool) (string, error) {
		var current int64
		if found {
			n, err := strconv.ParseInt(old, 10, 64)
			if err != nil {
				return "", fmt.Errorf("ERR hash value is not an integer")
			}
			current = n
		}
		var ok bool
		out, ok = checkedInteger(current, delta, false)
		if !ok {
			return "", fmt.Errorf("ERR increment or decrement would overflow")
		}
		return strconv.FormatInt(out, 10), nil
	})
	return out, err
}

func (db *Database) HIncrByFloat(key, field string, delta float64) (float64, error) {
	var out float64
	err := db.incrementHash(key, field, func(old string, found bool) (string, error) {
		var current float64
		if found {
			n, err := strconv.ParseFloat(old, 64)
			if err != nil {
				return "", fmt.Errorf("ERR hash value is not a float")
			}
			current = n
		}
		out = current + delta
		if math.IsNaN(out) || math.IsInf(out, 0) {
			out = 0
			return "", fmt.Errorf("ERR increment would produce NaN or Infinity")
		}
		return strconv.FormatFloat(out, 'f', -1, 64), nil
	})
	return out, err
}
