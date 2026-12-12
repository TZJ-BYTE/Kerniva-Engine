package database

import (
	"maps"
	"math/rand"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func (db *Database) SAdd(key string, members []string) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if len(members) == 0 {
		return 0, nil
	}
	db.getLiveValue(key)
	if err := db.checkMemoryLimit(); err != nil {
		return 0, err
	}

	sh := db.getShard(key)
	now := time.Now().UnixMilli()

	var added int64

	sh.lock.Lock()
	if sh.data == nil {
		sh.data = make(map[string]*datastruct.DataValue)
	}
	dv, exists := sh.data[key]
	if !exists {
		dv = &datastruct.DataValue{ExpireTime: 0, LastAccessedAt: now}
		sh.data[strings.Clone(key)] = dv
	}

	var s *datastruct.Set
	if dv.Value == nil || (dv.ExpireTime > 0 && now > dv.ExpireTime) {
		s = &datastruct.Set{Data: make(map[string]struct{})}
		dv.Value = s
		dv.ExpireTime = 0
	} else {
		sv, ok := dv.Value.(*datastruct.Set)
		if !ok {
			sh.lock.Unlock()
			return 0, errWrongType
		}
		s = sv
		if s.Data == nil {
			s.Data = make(map[string]struct{})
		}
	}

	for _, member := range members {
		if s.Add(strings.Clone(member)) {
			added++
		}
	}
	dv.LastAccessedAt = now
	sh.lock.Unlock()

	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return added, nil
}

func (db *Database) SRem(key string, members []string) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if len(members) == 0 {
		return 0, nil
	}
	sh, dv, s, err := lockExisting[datastruct.Set](db, key)
	if s == nil {
		return 0, err
	}
	var removed int64

	for _, member := range members {
		if s.Remove(member) {
			removed++
		}
	}

	if len(s.Data) == 0 {
		delete(sh.data, key)
		dv = nil
	} else {
		dv.UpdateLastAccessed()
	}
	sh.lock.Unlock()

	if removed == 0 {
		// Persist access metadata without marking the key changed for WATCH.
		return 0, db.persistValue(key, dv)
	}
	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return removed, nil
}

func (db *Database) SIsMember(key, member string) (bool, error) {
	if err := db.lockOpen(); err != nil {
		return false, err
	}
	defer db.operationMu.Unlock()

	s, err := borrowValue[datastruct.Set](db, key)
	return s != nil && s.Contains(member), err
}

func (db *Database) sMembersLocked(key string) ([]string, error) {
	s, err := borrowValue[datastruct.Set](db, key)
	if err != nil {
		return nil, err
	}
	if s == nil {
		return []string{}, nil
	}
	members := s.Members()
	sort.Strings(members)
	return members, nil
}

func (db *Database) SCard(key string) (int64, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()

	s, err := borrowValue[datastruct.Set](db, key)
	if s == nil {
		return 0, err
	}
	return int64(len(s.Data)), nil
}

func (db *Database) SMIsMember(key string, members []string) ([]int64, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	results := make([]int64, len(members))
	if len(members) == 0 {
		return results, nil
	}
	s, err := borrowValue[datastruct.Set](db, key)
	if err != nil {
		return nil, err
	}
	if s != nil {
		for i, member := range members {
			if s.Contains(member) {
				results[i] = 1
			}
		}
	}
	return results, nil
}

func (db *Database) SPop(key string) (_ string, _ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	sh, dv, s, err := lockExisting[datastruct.Set](db, key)
	if s == nil {
		return "", false, err
	}
	var out string
	if len(s.Data) == 0 {
		sh.lock.Unlock()
		return "", false, nil
	}

	idx := rand.Intn(len(s.Data))
	i := 0
	for member := range s.Data {
		if i == idx {
			out = member
			delete(s.Data, member)
			break
		}
		i++
	}

	if len(s.Data) == 0 {
		delete(sh.data, key)
		dv = nil
	} else {
		dv.UpdateLastAccessed()
	}
	sh.lock.Unlock()

	if err := db.recordChange(key, dv); err != nil {
		return "", false, err
	}
	return out, true, nil
}

func (db *Database) SRandMember(key string) (string, bool, error) {
	if err := db.lockOpen(); err != nil {
		return "", false, err
	}
	defer db.operationMu.Unlock()

	s, err := borrowValue[datastruct.Set](db, key)
	if s == nil || len(s.Data) == 0 {
		return "", false, err
	}
	index := rand.Intn(len(s.Data))
	for member := range s.Data {
		if index == 0 {
			return member, true, nil
		}
		index--
	}
	return "", false, nil
}

func (db *Database) SScan(key string, cursor int, pattern string, count int) (int, []string, error) {
	if err := db.lockOpen(); err != nil {
		return 0, nil, err
	}
	defer db.operationMu.Unlock()

	members, err := db.sMembersLocked(key)
	if err != nil {
		return 0, nil, err
	}
	if cursor < 0 || cursor >= len(members) {
		return 0, []string{}, nil
	}
	result := make([]string, 0, max(0, min(count, len(members)-cursor)))
	idx := cursor
	for idx < len(members) && len(result) < count {
		member := members[idx]
		if pattern == "*" {
			result = append(result, member)
		} else {
			matched, err := path.Match(pattern, member)
			if err != nil {
				return 0, nil, err
			}
			if matched {
				result = append(result, member)
			}
		}
		idx++
	}

	nextCursor := 0
	if idx < len(members) {
		nextCursor = idx
	}
	return nextCursor, result, nil
}

func (db *Database) SMove(source, destination, member string) (_ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	// These lookups capture both keys before either can change.
	db.getLiveValue(source)
	db.getLiveValue(destination)
	if err := db.checkMemoryLimit(); err != nil {
		return false, err
	}

	now := time.Now().UnixMilli()
	shards := db.lockShardPair(source, destination)
	defer shards.unlock()

	srcDV, srcExists := shards.source.data[source]
	if !srcExists || srcDV == nil || (srcDV.ExpireTime > 0 && now > srcDV.ExpireTime) {
		return false, nil
	}

	srcSet, ok := srcDV.Value.(*datastruct.Set)
	if !ok {
		return false, errWrongType
	}
	if !srcSet.Remove(member) {
		return false, nil
	}

	if len(srcSet.Data) == 0 {
		delete(shards.source.data, source)
		srcDV = nil
	} else {
		srcDV.LastAccessedAt = now
	}

	if shards.destination.data == nil {
		shards.destination.data = make(map[string]*datastruct.DataValue)
	}
	dstDV, dstExists := shards.destination.data[destination]
	if !dstExists {
		dstDV = &datastruct.DataValue{ExpireTime: 0, LastAccessedAt: now}
		shards.destination.data[strings.Clone(destination)] = dstDV
	}

	var dstSet *datastruct.Set
	if dstDV.Value == nil || (dstDV.ExpireTime > 0 && now > dstDV.ExpireTime) {
		dstSet = &datastruct.Set{Data: make(map[string]struct{})}
		dstDV.Value = dstSet
		dstDV.ExpireTime = 0
	} else {
		sv, ok := dstDV.Value.(*datastruct.Set)
		if !ok {
			return false, errWrongType
		}
		dstSet = sv
		if dstSet.Data == nil {
			dstSet.Data = make(map[string]struct{})
		}
	}
	dstSet.Add(strings.Clone(member))
	dstDV.LastAccessedAt = now

	// When moving to the same key, only its final state belongs in the WAL.
	if source != destination {
		if err := db.recordChange(source, srcDV); err != nil {
			return false, err
		}
	}
	if err := db.recordChange(destination, dstDV); err != nil {
		return false, err
	}
	return true, nil
}

func (db *Database) setStore(destination string, keys []string, mode string) (count int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	sets, err := db.setInputs(keys)
	if err != nil {
		return 0, err
	}
	result := combineSets(sets, mode)
	if len(result) == 0 {
		_, err := db.deleteWithErrorLocked(destination)
		return 0, err
	}
	// The result owns its map even if destination is also a source.
	err = db.storeOwnedValue(destination, &datastruct.DataValue{
		Value:          &datastruct.Set{Data: result},
		LastAccessedAt: time.Now().UnixMilli(),
	})
	if err != nil {
		return 0, err
	}
	return int64(len(result)), nil
}

func (db *Database) setInputs(keys []string) ([]map[string]struct{}, error) {
	// Callers hold operationMu exclusively, so the maps remain stable. Check
	// all keys in argument order before reducing the sets or applying a limit.
	sets := make([]map[string]struct{}, len(keys))
	for i, key := range keys {
		set, err := borrowValue[datastruct.Set](db, key)
		if err != nil {
			return nil, err
		}
		if set != nil {
			sets[i] = set.Data
		}
	}
	return sets, nil
}

func (db *Database) setMembers(keys []string, mode string) ([]string, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()
	sets, err := db.setInputs(keys)
	if err != nil {
		return nil, err
	}
	result := []string{}
	switch {
	case len(sets) == 1:
		result = setMemberNames(sets[0])
	case mode == "inter":
		intersectSets(sets, 0, func(member string) { result = append(result, member) })
	default:
		result = setMemberNames(combineSets(sets, mode))
	}
	sort.Strings(result)
	return result, nil
}

func combineSets(sets []map[string]struct{}, mode string) map[string]struct{} {
	if len(sets) == 0 {
		return nil
	}
	if mode == "diff" || len(sets) == 1 {
		result := maps.Clone(sets[0])
		for _, set := range sets[1:] {
			if len(result) == 0 {
				break
			}
			if len(set) <= len(result) {
				for member := range set {
					delete(result, member)
				}
			} else {
				for member := range result {
					if _, found := set[member]; found {
						delete(result, member)
					}
				}
			}
		}
		return result
	}
	result := make(map[string]struct{})
	if mode == "union" {
		for _, set := range sets {
			maps.Copy(result, set)
		}
	} else {
		intersectSets(sets, 0, func(member string) { result[member] = struct{}{} })
	}
	return result
}

func intersectSets(sets []map[string]struct{}, limit int64, emit func(string)) int64 {
	if len(sets) == 0 {
		return 0
	}
	smallest := 0
	for i := 1; i < len(sets); i++ {
		if len(sets[i]) < len(sets[smallest]) {
			smallest = i
		}
	}
	if emit == nil && len(sets) == 1 {
		count := int64(len(sets[0]))
		if limit > 0 {
			count = min(count, limit)
		}
		return count
	}

	sets[0], sets[smallest] = sets[smallest], sets[0]
	var count int64
memberLoop:
	for member := range sets[0] {
		for _, set := range sets[1:] {
			if _, exists := set[member]; !exists {
				continue memberLoop
			}
		}
		if emit != nil {
			emit(member)
		}
		count++
		if limit > 0 && count == limit {
			break
		}
	}
	return count
}

func setMemberNames(set map[string]struct{}) []string {
	result := make([]string, 0, len(set))
	for member := range set {
		result = append(result, member)
	}
	return result
}

func (db *Database) SMembers(key string) (result0 []string, err error) {
	if err = db.lockOpen(); err != nil {
		return
	}
	defer db.operationMu.Unlock()
	return db.sMembersLocked(key)
}

func (db *Database) SInter(keys []string) ([]string, error) {
	return db.setMembers(keys, "inter")
}

func (db *Database) SUnion(keys []string) ([]string, error) {
	return db.setMembers(keys, "union")
}

func (db *Database) SDiff(keys []string) ([]string, error) {
	return db.setMembers(keys, "diff")
}

func (db *Database) SInterCard(keys []string, limit int64) (int64, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()
	sets, err := db.setInputs(keys)
	if err != nil {
		return 0, err
	}
	return intersectSets(sets, limit, nil), nil
}

func (db *Database) SInterStore(destination string, keys []string) (int64, error) {
	return db.setStore(destination, keys, "inter")
}

func (db *Database) SUnionStore(destination string, keys []string) (int64, error) {
	return db.setStore(destination, keys, "union")
}

func (db *Database) SDiffStore(destination string, keys []string) (int64, error) {
	return db.setStore(destination, keys, "diff")
}
