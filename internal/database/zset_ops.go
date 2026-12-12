package database

import (
	"fmt"
	"math"
	"math/rand"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

type zsetChange uint8

const (
	upsertScore zsetChange = iota
	removeMemberOrScore
	removeRankWindow
)

// editZSet runs inside a mutation. getLiveValue captures the before-image.
// finishMutation accounts for the final size and rolls back failed writes.
func (db *Database) editZSet(key string, change zsetChange, edit func(*datastruct.ZSet) error) error {
	create := change == upsertScore
	db.getLiveValue(key)
	if create {
		if err := db.checkMemoryLimit(); err != nil {
			return err
		}
	}
	sh := db.getShard(key)
	sh.lock.Lock()
	defer sh.lock.Unlock()
	dv := sh.data[key]
	fresh := dv == nil || dv.IsExpired()
	if fresh {
		if !create {
			return nil
		}
		dv = &datastruct.DataValue{Value: &datastruct.ZSet{}}
	}
	zs, ok := dv.Value.(*datastruct.ZSet)
	if !ok {
		return errWrongType
	}
	before := len(zs.Data)
	if err := edit(zs); err != nil {
		return err
	}
	// A member or score miss on a live key still refreshes LRU and writes
	// the WAL. An empty rank window (including a pop) does neither.
	if create || len(zs.Data) != before {
		db.BumpKeyVersions(key)
	} else if change == removeRankWindow {
		return nil
	}
	if len(zs.Data) == 0 {
		delete(sh.data, key)
		return db.persistValue(key, nil)
	}
	if fresh {
		if sh.data == nil {
			sh.data = make(map[string]*datastruct.DataValue)
		}
		sh.data[strings.Clone(key)] = dv
	}
	dv.UpdateLastAccessed()
	return db.persistValue(key, dv)
}

func (db *Database) ZAdd(key string, entries []datastruct.ZSetMember) (int64, error) {
	added, _, err := db.writeScores(key, entries, false)
	return added, err
}

func (db *Database) ZIncrBy(key, member string, delta float64) (float64, error) {
	_, score, err := db.writeScores(key, []datastruct.ZSetMember{{Member: member, Score: delta}}, true)
	return score, err
}

// ZINCRBY supplies exactly one delta. ZADD supplies absolute scores.
func (db *Database) writeScores(key string, entries []datastruct.ZSetMember, increment bool) (added int64, score float64, err error) {
	if err = db.lockOpen(); err != nil {
		return
	}
	defer db.operationMu.Unlock()
	apply := func(zs *datastruct.ZSet) error {
		if increment {
			entry := entries[0]
			next := zs.Data[entry.Member] + entry.Score
			if math.IsNaN(next) {
				return fmt.Errorf("ERR resulting score is not a number (NaN)")
			}
			zs.Add(entry.Member, next)
			score = next
			return nil
		}
		for _, entry := range entries {
			if math.IsNaN(entry.Score) {
				return fmt.Errorf("ERR value is not a valid float")
			}
		}
		added = zs.AddMany(entries)
		return nil
	}
	// Reordering an existing member changes neither length nor memory charge.
	if len(entries) == 1 && db.tryUpdateResident(key, func(dv *datastruct.DataValue, _ int64) (int64, bool) {
		zs, ok := dv.Value.(*datastruct.ZSet)
		if !ok || zs == nil {
			return 0, false
		}
		_, exists := zs.Data[entries[0].Member]
		return 0, exists && apply(zs) == nil
	}) {
		return added, score, nil
	}
	db.beginMutation()
	defer func() { err = db.finishMutation(err) }()
	if len(entries) != 0 {
		err = db.editZSet(key, upsertScore, apply)
	}
	return
}

func (db *Database) removeZSet(key string, change zsetChange, remove func(*datastruct.ZSet) int64) (removed int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	if remove == nil {
		return 0, nil
	}
	err = db.editZSet(key, change, func(zs *datastruct.ZSet) error {
		removed = remove(zs)
		return nil
	})
	return removed, err
}

func (db *Database) ZRem(key string, members []string) (int64, error) {
	if len(members) == 0 {
		return db.removeZSet(key, removeMemberOrScore, nil)
	}
	return db.removeZSet(key, removeMemberOrScore, func(zs *datastruct.ZSet) int64 {
		var removed int64
		for _, member := range members {
			if zs.Remove(member) {
				removed++
			}
		}
		return removed
	})
}

func (db *Database) ZRemRangeByRank(key string, start, stop int) (int64, error) {
	return db.removeZSet(key, removeRankWindow, func(zs *datastruct.ZSet) int64 {
		lo, hi, ok := datastruct.NormalizeRange(len(zs.Scores), start, stop)
		if !ok {
			return 0
		}
		return zs.RemoveRange(lo, hi+1)
	})
}

func (db *Database) ZRemRangeByScore(key string, min, max float64) (int64, error) {
	return db.removeZSet(key, removeMemberOrScore, func(zs *datastruct.ZSet) int64 {
		return zs.RemoveRange(zs.ScoreRange(min, max))
	})
}

func (db *Database) ZPop(key string, max bool) ([]string, error) {
	var item datastruct.ZSetMember
	n, err := db.removeZSet(key, removeRankWindow, func(zs *datastruct.ZSet) int64 {
		if len(zs.Scores) == 0 {
			return 0
		}
		i := 0
		if max {
			i = len(zs.Scores) - 1
		}
		item = zs.Scores[i]
		return zs.RemoveRange(i, i+1)
	})
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return []string{}, nil
	}
	return []string{item.Member, strconv.FormatFloat(item.Score, 'f', -1, 64)}, nil
}

func (db *Database) ZCard(key string) (int64, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if zs == nil {
		return 0, err
	}
	return int64(len(zs.Data)), nil
}

func (db *Database) ZScore(key, member string) (float64, bool, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if zs == nil {
		return 0, false, err
	}
	score, ok := zs.Data[member]
	return score, ok, nil
}

func (db *Database) ZMScore(key string, members []string) ([]*float64, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if err != nil {
		return nil, err
	}
	out := make([]*float64, len(members))
	if zs != nil {
		for i, member := range members {
			if score, ok := zs.Data[member]; ok {
				out[i] = &score
			}
		}
	}
	return out, nil
}

func (db *Database) ZRank(key, member string, reverse bool) (int64, bool, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if zs == nil {
		return 0, false, err
	}
	rank, found := zs.Rank(member)
	if found && reverse {
		rank = len(zs.Scores) - 1 - rank
	}
	return int64(rank), found, nil
}

func (db *Database) ZCount(key string, min, max float64) (int64, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if zs == nil {
		return 0, err
	}
	lo, hi := zs.ScoreRange(min, max)
	return int64(hi - lo), nil
}

func (db *Database) ZRange(key string, start, stop int, reverse, withScores bool) ([]string, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if err != nil {
		return nil, err
	}
	if zs == nil {
		return []string{}, nil
	}
	length := len(zs.Scores)
	lo, hi, ok := datastruct.NormalizeRange(length, start, stop)
	if !ok {
		return []string{}, nil
	}
	if reverse {
		lo, hi = length-1-hi, length-1-lo
	}
	return zsetRangeValues(zs.Scores[lo:hi+1], reverse, withScores), nil
}

func (db *Database) ZRangeByScore(key string, min, max float64, withScores, reverse bool) ([]string, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if err != nil {
		return nil, err
	}
	if zs == nil {
		return []string{}, nil
	}
	lo, hi := zs.ScoreRange(min, max)
	return zsetRangeValues(zs.Scores[lo:hi], reverse, withScores), nil
}

func zsetRangeValues(items []datastruct.ZSetMember, reverse, withScores bool) []string {
	size := len(items)
	if withScores {
		size *= 2
	}
	out := make([]string, 0, size)
	for i := range items {
		if reverse {
			i = len(items) - 1 - i
		}
		item := items[i]
		out = append(out, item.Member)
		if withScores {
			out = append(out, strconv.FormatFloat(item.Score, 'f', -1, 64))
		}
	}
	return out
}

func (db *Database) ZRandMember(key string) (string, float64, bool, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if zs == nil || len(zs.Scores) == 0 {
		return "", 0, false, err
	}
	item := zs.Scores[rand.Intn(len(zs.Scores))]
	return item.Member, item.Score, true, nil
}

func (db *Database) ZRandMembers(key string, count int, withScores bool) ([]string, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if err != nil {
		return nil, err
	}
	if zs == nil || len(zs.Scores) == 0 || count == 0 {
		return []string{}, nil
	}
	return sampleStrings(len(zs.Scores), count, withScores, func(out []string, i int) []string {
		item := zs.Scores[i]
		out = append(out, item.Member)
		if withScores {
			out = append(out, strconv.FormatFloat(item.Score, 'f', -1, 64))
		}
		return out
	})
}

func (db *Database) ZScan(key string, cursor int, pattern string, count int) (int, []string, error) {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	zs, err := borrowValue[datastruct.ZSet](db, key)
	if err != nil {
		return 0, nil, err
	}
	if zs == nil || cursor >= len(zs.Scores) {
		return 0, []string{}, nil
	}
	if cursor < 0 || count < 0 {
		return 0, nil, fmt.Errorf("ERR value is not an integer or out of range")
	}
	entries := zs.Scores
	limit := min(count, len(entries)-cursor) * 2
	result := make([]string, 0, limit)
	for cursor < len(entries) && len(result) < limit {
		entry := entries[cursor]
		cursor++
		if pattern != "*" {
			matched, err := path.Match(pattern, entry.Member)
			if err != nil {
				return 0, nil, fmt.Errorf("ERR invalid pattern")
			}
			if !matched {
				continue
			}
		}
		result = append(result, entry.Member, strconv.FormatFloat(entry.Score, 'f', -1, 64))
	}
	if cursor >= len(entries) {
		cursor = 0
	}
	return cursor, result, nil
}

func (db *Database) ZUnion(keys []string, weights []float64, aggregate string) ([]datastruct.ZSetMember, error) {
	return db.readZSetOp(keys, weights, aggregate, "union")
}

func (db *Database) ZInter(keys []string, weights []float64, aggregate string) ([]datastruct.ZSetMember, error) {
	return db.readZSetOp(keys, weights, aggregate, "inter")
}

func (db *Database) ZDiff(keys []string) ([]datastruct.ZSetMember, error) {
	return db.readZSetOp(keys, nil, "", "diff")
}

func (db *Database) readZSetOp(keys []string, weights []float64, aggregate, mode string) ([]datastruct.ZSetMember, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()
	result, err := db.zsetOp(keys, weights, aggregate, mode)
	if err != nil {
		return nil, err
	}
	return datastruct.SortedZSetMembers(result), nil
}

func (db *Database) ZUnionStore(destination string, keys []string, weights []float64, aggregate string) (int64, error) {
	return db.zsetStore(destination, keys, weights, aggregate, "union")
}

func (db *Database) ZInterStore(destination string, keys []string, weights []float64, aggregate string) (int64, error) {
	return db.zsetStore(destination, keys, weights, aggregate, "inter")
}

func (db *Database) ZDiffStore(destination string, keys []string) (int64, error) {
	return db.zsetStore(destination, keys, nil, "", "diff")
}

func (db *Database) zsetStore(destination string, keys []string, weights []float64, aggregate, mode string) (count int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	result, err := db.zsetOp(keys, weights, aggregate, mode)
	if err != nil {
		return 0, err
	}
	if len(result) == 0 {
		_, err := db.deleteWithErrorLocked(destination)
		return 0, err
	}
	err = db.storeOwnedValue(destination, &datastruct.DataValue{
		Value:          &datastruct.ZSet{Data: result, Scores: datastruct.SortedZSetMembers(result)},
		LastAccessedAt: time.Now().UnixMilli(),
	})
	if err != nil {
		return 0, err
	}
	return int64(len(result)), nil
}

func (db *Database) zsetOp(keys []string, weights []float64, aggregate, mode string) (map[string]float64, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if mode != "diff" {
		var err error
		aggregate, err = normalizeZSetAggregate(aggregate)
		if err != nil {
			return nil, err
		}
		if len(weights) != 0 && len(weights) != len(keys) {
			return nil, fmt.Errorf("ERR syntax error")
		}
		for _, weight := range weights {
			if math.IsNaN(weight) {
				return nil, fmt.Errorf("ERR weight value is not a float")
			}
		}
	}
	// Validate every input even if an earlier empty set determines the result.
	sets := make([]map[string]float64, len(keys))
	for i, key := range keys {
		zs, err := borrowValue[datastruct.ZSet](db, key)
		if err != nil {
			return nil, err
		}
		if zs != nil {
			sets[i] = zs.Data
		}
	}
	result := make(map[string]float64, len(sets[0]))
	if mode == "diff" {
		for member, score := range sets[0] {
			result[member] = score
		}
		for _, set := range sets[1:] {
			for member := range set {
				delete(result, member)
			}
		}
		return result, nil
	}
	for i, set := range sets {
		weight := 1.0
		if len(weights) != 0 {
			weight = weights[i]
		}
		if mode == "inter" && i > 0 {
			for member, current := range result {
				score, exists := set[member]
				if !exists {
					delete(result, member)
				} else {
					result[member] = aggregateZSetScore(current, score*weight, aggregate)
				}
			}
			if len(result) == 0 {
				break
			}
			continue
		}
		for member, score := range set {
			weighted := score * weight
			if current, exists := result[member]; exists {
				weighted = aggregateZSetScore(current, weighted, aggregate)
			}
			result[member] = weighted
		}
	}
	for _, score := range result {
		if math.IsNaN(score) {
			return nil, fmt.Errorf("ERR resulting score is not a number (NaN)")
		}
	}
	return result, nil
}

func normalizeZSetAggregate(aggregate string) (string, error) {
	if aggregate == "" {
		return "SUM", nil
	}
	aggregate = strings.ToUpper(aggregate)
	switch aggregate {
	case "SUM", "MIN", "MAX":
		return aggregate, nil
	default:
		return "", fmt.Errorf("ERR syntax error")
	}
}

func aggregateZSetScore(current, next float64, aggregate string) float64 {
	switch aggregate {
	case "MIN":
		if next < current {
			return next
		}
		return current
	case "MAX":
		if next > current {
			return next
		}
		return current
	default:
		return current + next
	}
}
