package database

import (
	"fmt"
	"strings"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func listPop(list *datastruct.List, fromLeft bool) (string, bool) {
	if fromLeft {
		return list.PopLeft()
	}
	return list.PopRight()
}

func listPush(list *datastruct.List, value string, toLeft bool) {
	if toLeft {
		list.PushLeft(value)
		return
	}
	list.PushRight(value)
}

func listPopCount(list *datastruct.List, fromLeft bool, count int) []string {
	if count <= 0 || len(list.Data) == 0 {
		return []string{}
	}
	if count > len(list.Data) {
		count = len(list.Data)
	}

	out := make([]string, count)
	if fromLeft {
		copy(out, list.Data[:count])
		list.Data = list.Data[count:]
		return out
	}

	start := len(list.Data) - count
	for i := 0; i < count; i++ {
		out[i] = list.Data[len(list.Data)-1-i]
	}
	list.Data = list.Data[:start]
	return out
}

func listPositions(data []string, element string, rank, count, maxLen int) []int {
	if len(data) == 0 {
		return nil
	}

	if rank > 0 {
		limit := len(data)
		if maxLen > 0 && maxLen < limit {
			limit = maxLen
		}
		matchesSeen := 0
		out := make([]int, 0, 1)
		for i := 0; i < limit; i++ {
			if data[i] != element {
				continue
			}
			matchesSeen++
			if matchesSeen < rank {
				continue
			}
			out = append(out, i)
			if count < 0 || (count > 0 && len(out) >= count) {
				break
			}
		}
		return out
	}

	start := len(data) - 1
	minIndex := 0
	if maxLen > 0 && maxLen < len(data) {
		minIndex = len(data) - maxLen
	}
	matchesSeen := 0
	out := make([]int, 0, 1)
	for i := start; i >= minIndex; i-- {
		if data[i] != element {
			continue
		}
		matchesSeen++
		if -matchesSeen > rank {
			continue
		}
		out = append(out, i)
		if count < 0 || (count > 0 && len(out) >= count) {
			break
		}
	}
	return out
}

func (db *Database) pushList(key string, values []string, left bool, mustExist bool) (int, error) {
	if len(values) == 0 {
		return 0, nil
	}
	if _, exists := db.getLiveValue(key); mustExist && !exists {
		return 0, nil
	}
	if err := db.checkMemoryLimit(); err != nil {
		return 0, err
	}

	sh := db.getShard(key)
	now := time.Now().UnixMilli()

	sh.lock.Lock()
	if sh.data == nil {
		sh.data = make(map[string]*datastruct.DataValue)
	}
	dv, exists := sh.data[key]
	if !exists {
		if mustExist {
			sh.lock.Unlock()
			return 0, nil
		}
		dv = &datastruct.DataValue{ExpireTime: 0, LastAccessedAt: now}
		sh.data[strings.Clone(key)] = dv
	}

	var list *datastruct.List
	if dv.Value == nil || (dv.ExpireTime > 0 && now > dv.ExpireTime) {
		list = &datastruct.List{Data: make([]string, 0)}
		dv.Value = list
		dv.ExpireTime = 0
	} else {
		l, ok := dv.Value.(*datastruct.List)
		if !ok {
			sh.lock.Unlock()
			return 0, errWrongType
		}
		list = l
	}

	if left {
		n := len(values)
		newData := make([]string, n+len(list.Data))
		for i := 0; i < n; i++ {
			newData[n-1-i] = strings.Clone(values[i])
		}
		copy(newData[n:], list.Data)
		list.Data = newData
	} else {
		for i := range values {
			list.Data = append(list.Data, strings.Clone(values[i]))
		}
	}

	dv.LastAccessedAt = now
	sh.lock.Unlock()

	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return len(list.Data), nil
}

func (db *Database) LPush(key string, values []string) (_ int, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.pushList(key, values, true, false)
}

func (db *Database) RPush(key string, values []string) (_ int, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.pushList(key, values, false, false)
}

func (db *Database) LPushX(key string, values []string) (_ int, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.pushList(key, values, true, true)
}

func (db *Database) RPushX(key string, values []string) (_ int, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.pushList(key, values, false, true)
}

func (db *Database) popList(key string, fromLeft bool, count int) ([]string, bool, error) {
	sh, dv, list, err := lockExisting[datastruct.List](db, key)
	if list == nil {
		return nil, false, err
	}
	if count == 0 {
		sh.lock.Unlock()
		return []string{}, true, nil
	}

	values := listPopCount(list, fromLeft, count)
	if len(values) == 0 {
		sh.lock.Unlock()
		return []string{}, true, nil
	}
	if len(list.Data) == 0 {
		delete(sh.data, key)
		dv = nil
	} else {
		dv.UpdateLastAccessed()
	}
	sh.lock.Unlock()

	if err := db.recordChange(key, dv); err != nil {
		return nil, false, err
	}
	return values, true, nil
}

func (db *Database) LPop(key string) (_ string, _ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	values, ok, err := db.popList(key, true, 1)
	if err != nil || !ok || len(values) == 0 {
		return "", ok, err
	}
	return values[0], true, nil
}

func (db *Database) LPopCount(key string, count int) (_ []string, _ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.popList(key, true, count)
}

func (db *Database) RPop(key string) (_ string, _ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	values, ok, err := db.popList(key, false, 1)
	if err != nil || !ok || len(values) == 0 {
		return "", ok, err
	}
	return values[0], true, nil
}

func (db *Database) RPopCount(key string, count int) (_ []string, _ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.popList(key, false, count)
}

func (db *Database) LLen(key string) (int, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()

	list, err := borrowValue[datastruct.List](db, key)
	if list == nil {
		return 0, err
	}
	return len(list.Data), nil
}

func (db *Database) LRange(key string, start, stop int) ([]string, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	list, err := borrowValue[datastruct.List](db, key)
	if err != nil {
		return nil, err
	}
	if list == nil {
		return []string{}, nil
	}
	return append([]string{}, list.Range(start, stop)...), nil
}

func (db *Database) LIndex(key string, index int) (string, bool, error) {
	if err := db.lockOpen(); err != nil {
		return "", false, err
	}
	defer db.operationMu.Unlock()

	list, err := borrowValue[datastruct.List](db, key)
	if list == nil {
		return "", false, err
	}
	if index < 0 {
		index += len(list.Data)
	}
	if index < 0 || index >= len(list.Data) {
		return "", false, nil
	}
	return list.Data[index], true, nil
}

func (db *Database) LSet(key string, index int, value string) (err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	sh, dv, list, err := lockExisting[datastruct.List](db, key)
	if err != nil {
		return err
	}
	if list == nil {
		return fmt.Errorf("ERR no such key")
	}

	length := len(list.Data)
	if index < 0 {
		index = length + index
	}
	if index < 0 || index >= length {
		sh.lock.Unlock()
		return fmt.Errorf("ERR index out of range")
	}

	list.Data[index] = strings.Clone(value)
	dv.UpdateLastAccessed()
	sh.lock.Unlock()

	return db.recordChange(key, dv)
}

func (db *Database) LTrim(key string, start, stop int) (err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	sh, dv, list, err := lockExisting[datastruct.List](db, key)
	if list == nil {
		return err
	}

	lo, hi, hasRange := datastruct.NormalizeRange(len(list.Data), start, stop)
	if !hasRange {
		delete(sh.data, key)
		dv = nil
	} else {
		trimmed := make([]string, hi-lo+1)
		copy(trimmed, list.Data[lo:hi+1])
		list.Data = trimmed
		dv.UpdateLastAccessed()
	}
	sh.lock.Unlock()

	return db.recordChange(key, dv)
}

func (db *Database) LPos(key, element string, rank, count, maxLen int) ([]int, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	list, err := borrowValue[datastruct.List](db, key)
	if err != nil {
		return nil, err
	}
	if list == nil {
		return []int{}, nil
	}
	return listPositions(list.Data, element, rank, count, maxLen), nil
}

func (db *Database) LRem(key string, count int, value string) (_ int, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	sh, dv, list, err := lockExisting[datastruct.List](db, key)
	if list == nil {
		return 0, err
	}
	// For a negative count, locate the suffix containing the last matches.
	// Incrementing toward zero also works for the minimum representable int.
	start := 0
	if count < 0 {
		start = len(list.Data)
		for start > 0 && count < 0 {
			start--
			if list.Data[start] == value {
				count++
			}
		}
	}
	removed := 0
	filtered := list.Data[:start]
	for _, item := range list.Data[start:] {
		if item == value && (count <= 0 || removed < count) {
			removed++
			continue
		}
		filtered = append(filtered, item)
	}

	if removed == 0 {
		sh.lock.Unlock()
		return 0, nil
	}
	if len(filtered) == 0 {
		delete(sh.data, key)
		dv = nil
	} else {
		clear(list.Data[len(filtered):])
		if len(filtered) < cap(filtered)/2 {
			filtered = append([]string(nil), filtered...)
		}
		list.Data = filtered
		dv.UpdateLastAccessed()
	}
	sh.lock.Unlock()

	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return removed, nil
}

func (db *Database) lMoveLocked(source, destination string, fromLeft, toLeft bool) (string, bool, error) {
	db.getLiveValue(source)
	db.getLiveValue(destination)
	if err := db.checkMemoryLimit(); err != nil {
		return "", false, err
	}

	if source == destination {
		sh := db.getShard(source)
		now := time.Now().UnixMilli()

		sh.lock.Lock()
		dv, exists := sh.data[source]
		if !exists || dv == nil || (dv.ExpireTime > 0 && now > dv.ExpireTime) {
			sh.lock.Unlock()
			return "", false, nil
		}
		list, ok := dv.Value.(*datastruct.List)
		if !ok {
			sh.lock.Unlock()
			return "", false, errWrongType
		}
		if len(list.Data) == 0 {
			sh.lock.Unlock()
			return "", false, nil
		}

		moved, _ := listPop(list, fromLeft)
		listPush(list, strings.Clone(moved), toLeft)
		dv.LastAccessedAt = now
		sh.lock.Unlock()

		if err := db.recordChange(source, dv); err != nil {
			return "", false, err
		}
		return moved, true, nil
	}

	now := time.Now().UnixMilli()
	shards := db.lockShardPair(source, destination)
	defer shards.unlock()

	srcDV, exists := shards.source.data[source]
	if !exists || srcDV == nil || (srcDV.ExpireTime > 0 && now > srcDV.ExpireTime) {
		return "", false, nil
	}
	srcList, ok := srcDV.Value.(*datastruct.List)
	if !ok {
		return "", false, errWrongType
	}
	if len(srcList.Data) == 0 {
		return "", false, nil
	}

	if shards.destination.data == nil {
		shards.destination.data = make(map[string]*datastruct.DataValue)
	}
	dstDV, dstExists := shards.destination.data[destination]
	if !dstExists {
		dstDV = &datastruct.DataValue{ExpireTime: 0, LastAccessedAt: now}
		shards.destination.data[strings.Clone(destination)] = dstDV
	}
	var dstList *datastruct.List
	if dstDV.Value == nil || (dstDV.ExpireTime > 0 && now > dstDV.ExpireTime) {
		dstList = &datastruct.List{Data: make([]string, 0, 1)}
		dstDV.Value = dstList
		dstDV.ExpireTime = 0
	} else {
		lv, ok := dstDV.Value.(*datastruct.List)
		if !ok {
			return "", false, errWrongType
		}
		dstList = lv
	}

	moved, _ := listPop(srcList, fromLeft)
	if len(srcList.Data) == 0 {
		delete(shards.source.data, source)
		srcDV = nil
	} else {
		srcDV.LastAccessedAt = now
	}

	listPush(dstList, strings.Clone(moved), toLeft)
	dstDV.LastAccessedAt = now

	if err := db.recordChange(source, srcDV); err != nil {
		return "", false, err
	}
	if err := db.recordChange(destination, dstDV); err != nil {
		return "", false, err
	}
	return moved, true, nil
}

func (db *Database) RPopLPush(source, destination string) (_ string, _ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.lMoveLocked(source, destination, false, true)
}

func (db *Database) LMPop(keys []string, fromLeft bool, count int) (_ string, _ []string, _ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	for _, key := range keys {
		values, ok, err := db.popList(key, fromLeft, count)
		if err != nil {
			return "", nil, false, err
		}
		if !ok {
			continue
		}
		if len(values) == 0 {
			continue
		}
		return key, values, true, nil
	}
	return "", nil, false, nil
}

func (db *Database) LMove(source, destination string, fromLeft, toLeft bool) (result0 string, result1 bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.lMoveLocked(source, destination, fromLeft, toLeft)
}
