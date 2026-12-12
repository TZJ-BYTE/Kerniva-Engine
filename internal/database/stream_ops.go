package database

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

type streamID = datastruct.StreamID

var maxStreamID = streamID{MS: math.MaxUint64, Seq: math.MaxUint64}

func formatStreamID(id streamID) string {
	return strconv.FormatUint(id.MS, 10) + "-" + strconv.FormatUint(id.Seq, 10)
}

func parseStreamIDString(raw string) (streamID, error) {
	if id, ok := datastruct.ParseStreamID(raw); ok {
		return id, nil
	}
	return streamID{}, fmt.Errorf("ERR Invalid stream ID specified as stream command argument")
}

func parseStreamCursor(raw string) (streamID, error) {
	if !strings.Contains(raw, "-") {
		raw += "-0"
	}
	return parseStreamIDString(raw)
}

func parseStreamBound(raw string, end bool) (streamID, error) {
	switch raw {
	case "-":
		return streamID{}, nil
	case "+":
		return maxStreamID, nil
	}

	if !strings.Contains(raw, "-") {
		ms, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return streamID{}, fmt.Errorf("ERR Invalid stream ID specified as stream command argument")
		}
		if end {
			return streamID{MS: ms, Seq: ^uint64(0)}, nil
		}
		return streamID{MS: ms, Seq: 0}, nil
	}

	return parseStreamIDString(raw)
}

func nextStreamID(s *datastruct.Stream, raw string) (streamID, error) {
	last := streamID{MS: s.LastMS, Seq: s.LastSeq}

	if raw == "*" {
		now := uint64(time.Now().UnixMilli())
		if now > last.MS {
			return streamID{MS: now}, nil
		}
		if last.Seq < math.MaxUint64 {
			return streamID{MS: last.MS, Seq: last.Seq + 1}, nil
		}
		if last.MS == math.MaxUint64 {
			return streamID{}, fmt.Errorf("ERR The stream has exhausted the last possible ID, unable to add more items")
		}
		return streamID{MS: last.MS + 1}, nil
	}

	msText, seqText, ok := strings.Cut(raw, "-")
	if !ok {
		return streamID{}, fmt.Errorf("ERR Invalid stream ID specified as stream command argument")
	}

	ms, err := strconv.ParseUint(msText, 10, 64)
	if err != nil {
		return streamID{}, fmt.Errorf("ERR Invalid stream ID specified as stream command argument")
	}

	var seq uint64
	if seqText == "*" {
		if ms < last.MS {
			return streamID{}, fmt.Errorf("ERR The ID specified in XADD is equal or smaller than the target stream top item")
		}
		if ms == last.MS && last.Seq < math.MaxUint64 {
			seq = last.Seq + 1
		}
	} else {
		seq, err = strconv.ParseUint(seqText, 10, 64)
		if err != nil {
			return streamID{}, fmt.Errorf("ERR Invalid stream ID specified as stream command argument")
		}
	}

	id := streamID{MS: ms, Seq: seq}
	if id.MS == 0 && id.Seq == 0 {
		return streamID{}, fmt.Errorf("ERR The ID specified in XADD must be greater than 0-0")
	}
	if id.Compare(last) <= 0 {
		return streamID{}, fmt.Errorf("ERR The ID specified in XADD is equal or smaller than the target stream top item")
	}
	return id, nil
}

func cloneStreamFields(fields []string) []string {
	out := make([]string, len(fields))
	for i := range fields {
		out[i] = strings.Clone(fields[i])
	}
	return out
}

// addStreamEntry leaves the stream unchanged on an invalid ID or a declined
// memory reservation. A negative budget uses normal transaction accounting.
func addStreamEntry(stream *datastruct.Stream, rawID string, fields []string, maxLen int, budget int64) (string, int64, error) {
	id, err := nextStreamID(stream, rawID)
	if err != nil {
		return "", 0, err
	}
	entry := datastruct.StreamEntry{ID: formatStreamID(id), Fields: fields}
	var delta int64
	if budget >= 0 {
		delta = entry.ApproximateSize()
		if delta < 0 || delta > budget {
			return "", 0, nil
		}
	}
	entry.Fields = cloneStreamFields(fields)
	stream.Entries = append(stream.Entries, entry)
	stream.LastMS, stream.LastSeq = id.MS, id.Seq
	if maxLen >= 0 && len(stream.Entries) > maxLen {
		stream.Entries = append([]datastruct.StreamEntry(nil), stream.Entries[len(stream.Entries)-maxLen:]...)
	}
	return entry.ID, delta, nil
}

func (db *Database) XAdd(key, rawID string, fields []string, maxLen int, noMkStream bool) (_ string, err error) {
	if err = db.lockOpen(); err != nil {
		return
	}
	defer db.operationMu.Unlock()

	if len(fields) == 0 || len(fields)%2 != 0 {
		return "", fmt.Errorf("ERR wrong number of arguments for 'xadd' command")
	}
	var createdID string
	if db.tryUpdateResident(key, func(dv *datastruct.DataValue, available int64) (int64, bool) {
		stream, ok := dv.Value.(*datastruct.Stream)
		if !ok || stream == nil || (maxLen >= 0 && len(stream.Entries) >= maxLen) {
			return 0, false
		}
		id, delta, addErr := addStreamEntry(stream, rawID, fields, maxLen, available)
		createdID, err = id, addErr
		return delta, id != ""
	}) || err != nil {
		return createdID, err
	}

	db.beginMutation()
	defer func() { err = db.finishMutation(err) }()
	db.getLiveValue(key)
	if err := db.checkMemoryLimit(); err != nil {
		return "", err
	}

	sh := db.getShard(key)
	now := time.Now().UnixMilli()

	sh.lock.Lock()
	if sh.data == nil {
		sh.data = make(map[string]*datastruct.DataValue)
	}

	dv, exists := sh.data[key]
	if !exists {
		if noMkStream {
			sh.lock.Unlock()
			return "", nil
		}
		dv = &datastruct.DataValue{ExpireTime: 0, LastAccessedAt: now}
		sh.data[strings.Clone(key)] = dv
	}

	var stream *datastruct.Stream
	if dv.Value == nil || (dv.ExpireTime > 0 && now > dv.ExpireTime) {
		if noMkStream {
			delete(sh.data, key)
			sh.lock.Unlock()
			return "", nil
		}
		stream = &datastruct.Stream{}
		dv.Value = stream
		dv.ExpireTime = 0
	} else {
		sv, ok := dv.Value.(*datastruct.Stream)
		if !ok {
			sh.lock.Unlock()
			return "", errWrongType
		}
		stream = sv
	}

	createdID, _, err = addStreamEntry(stream, rawID, fields, maxLen, -1)
	if err != nil {
		sh.lock.Unlock()
		return "", err
	}

	dv.LastAccessedAt = now
	sh.lock.Unlock()
	if err := db.recordChange(key, dv); err != nil {
		return "", err
	}
	return createdID, nil
}

func (db *Database) XLen(key string) (int64, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()

	stream, err := borrowValue[datastruct.Stream](db, key)
	if stream == nil {
		return 0, err
	}
	return int64(len(stream.Entries)), nil
}

// streamRange returns a detached window in the requested order. XREAD excludes
// the lower bound, while XRANGE and XREVRANGE include both endpoints.
func streamRange(stream *datastruct.Stream, low, high streamID, count int, reverse, after bool) []datastruct.StreamEntry {
	entries := stream.Entries
	ordered := stream.OrderedIDs()
	lower := func(id streamID) bool {
		return id.Compare(low) > 0 || (!after && id == low)
	}
	size := 0
	if ordered {
		left := sort.Search(len(entries), func(i int) bool {
			id, _ := datastruct.ParseStreamID(entries[i].ID)
			return lower(id)
		})
		entries = entries[left:]
		end := sort.Search(len(entries), func(i int) bool {
			id, _ := datastruct.ParseStreamID(entries[i].ID)
			return id.Compare(high) > 0
		})
		entries = entries[:end]
		size = len(entries)
		if count > 0 {
			size = min(size, count)
		}
	}
	out := make([]datastruct.StreamEntry, 0, size)
	for i := 0; i < len(entries); i++ {
		index := i
		if reverse {
			index = len(entries) - 1 - i
		}
		entry := entries[index]
		if !ordered {
			id, ok := datastruct.ParseStreamID(entry.ID)
			if !ok || !lower(id) || id.Compare(high) > 0 {
				continue
			}
		}
		// The strings are immutable. Only the field slice needs a copy.
		entry.Fields = append([]string{}, entry.Fields...)
		out = append(out, entry)
		if count > 0 && len(out) >= count {
			break
		}
	}
	return out
}

func (db *Database) XRange(key, start, end string, count int, reverse bool) ([]datastruct.StreamEntry, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	stream, lookupErr := borrowValue[datastruct.Stream](db, key)
	low, err := parseStreamBound(start, false)
	if err != nil {
		return nil, err
	}
	high, err := parseStreamBound(end, true)
	if err != nil {
		return nil, err
	}
	if lookupErr != nil {
		return nil, lookupErr
	}
	if stream == nil {
		return []datastruct.StreamEntry{}, nil
	}
	if reverse {
		low, high = high, low
	}
	return streamRange(stream, low, high, count, reverse, false), nil
}

func (db *Database) XDel(key string, ids []string) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if len(ids) == 0 {
		return 0, nil
	}
	sh, dv, stream, err := lockExisting[datastruct.Stream](db, key)
	if stream == nil {
		return 0, err
	}
	var removed int64

	toDelete := make(map[string]struct{}, len(ids))
	for i := range ids {
		toDelete[ids[i]] = struct{}{}
	}
	filtered := stream.Entries[:0]
	for i := range stream.Entries {
		if _, ok := toDelete[stream.Entries[i].ID]; ok {
			removed++
			continue
		}
		filtered = append(filtered, stream.Entries[i])
	}
	if removed == 0 {
		sh.lock.Unlock()
		return 0, nil
	}
	stream.Entries = append([]datastruct.StreamEntry(nil), filtered...)
	dv.UpdateLastAccessed()
	sh.lock.Unlock()
	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return removed, nil
}

func (db *Database) XTrim(key string, maxLen int) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	sh, dv, stream, err := lockExisting[datastruct.Stream](db, key)
	if stream == nil {
		return 0, err
	}
	var removed int64
	if maxLen < 0 {
		sh.lock.Unlock()
		return 0, fmt.Errorf("ERR value is out of range, must be positive")
	}
	if len(stream.Entries) <= maxLen {
		sh.lock.Unlock()
		return 0, nil
	}

	removed = int64(len(stream.Entries) - maxLen)
	stream.Entries = append([]datastruct.StreamEntry(nil), stream.Entries[len(stream.Entries)-maxLen:]...)
	dv.UpdateLastAccessed()
	sh.lock.Unlock()
	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return removed, nil
}

// XReadResult XREAD 单条 stream 的结果
type XReadResult struct {
	Key     string
	Entries []datastruct.StreamEntry
}

// XRead 从多个 stream 读取数据（从指定 id 之后开始）
func (db *Database) XRead(keys []string, ids []string, count int) ([]XReadResult, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	if len(keys) == 0 || len(keys) != len(ids) {
		return nil, fmt.Errorf("ERR Unbalanced XREAD list of streams: for each stream key an ID must be specified")
	}
	results := make([]XReadResult, 0, len(keys))
	for i, key := range keys {
		stream, lookupErr := borrowValue[datastruct.Stream](db, key)
		raw := ids[i]
		if raw == "$" {
			raw = "0-0"
			if stream != nil && len(stream.Entries) > 0 {
				raw = stream.Entries[len(stream.Entries)-1].ID
			}
		}
		cursor, err := parseStreamBound(raw, false)
		if err != nil {
			return nil, err
		}
		if lookupErr != nil {
			return nil, lookupErr
		}
		if stream == nil {
			continue
		}
		entries := streamRange(stream, cursor, maxStreamID, count, false, true)
		if len(entries) > 0 {
			results = append(results, XReadResult{Key: key, Entries: entries})
		}
	}
	return results, nil
}

// XGroupCreate 创建消费者组
func (db *Database) XGroupCreate(key, groupName, startID string, mkStream bool) (err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	db.getLiveValue(key)
	sh := db.getShard(key)
	now := time.Now().UnixMilli()

	sh.lock.Lock()
	if sh.data == nil {
		sh.data = make(map[string]*datastruct.DataValue)
	}

	var stream *datastruct.Stream

	dv, exists := sh.data[key]
	if !exists || dv == nil || (dv.ExpireTime > 0 && now > dv.ExpireTime) {
		if !mkStream {
			sh.lock.Unlock()
			return fmt.Errorf("ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.")
		}
		stream = &datastruct.Stream{}
		dv = &datastruct.DataValue{ExpireTime: 0, LastAccessedAt: now, Value: stream}
		sh.data[strings.Clone(key)] = dv
	} else {
		var ok bool
		stream, ok = dv.Value.(*datastruct.Stream)
		if !ok {
			sh.lock.Unlock()
			return errWrongType
		}
		// Check if group already exists
		for _, g := range stream.Groups {
			if g.Name == groupName {
				sh.lock.Unlock()
				return fmt.Errorf("BUSYGROUP Consumer Group name already exists")
			}
		}
	}

	var groupID streamID
	if startID == "$" {
		groupID = streamID{MS: stream.LastMS, Seq: stream.LastSeq}
	} else {
		var err error
		groupID, err = parseStreamCursor(startID)
		if err != nil {
			sh.lock.Unlock()
			return err
		}
	}
	newGroup := datastruct.ConsumerGroup{
		Name:            strings.Clone(groupName),
		LastDeliveredID: formatStreamID(groupID),
	}
	stream.Groups = append(stream.Groups, newGroup)
	dv.LastAccessedAt = now
	sh.lock.Unlock()
	return db.recordChange(key, dv)
}

// XGroupDestroy 销毁消费者组
func (db *Database) XGroupDestroy(key, groupName string) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	sh, dv, stream, err := lockExisting[datastruct.Stream](db, key)
	if stream == nil {
		return 0, err
	}
	var destroyed int64

	for i := range stream.Groups {
		if stream.Groups[i].Name == groupName {
			stream.Groups = append(stream.Groups[:i], stream.Groups[i+1:]...)
			destroyed = 1
			break
		}
	}
	if destroyed == 0 {
		sh.lock.Unlock()
		return 0, nil
	}

	dv.UpdateLastAccessed()
	sh.lock.Unlock()
	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return destroyed, nil
}

// XGroupSetID 设置消费者组最后投递 ID
func (db *Database) XGroupSetID(key, groupName, lastID string) (err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	sh, dv, stream, err := lockExisting[datastruct.Stream](db, key)
	if err != nil {
		return err
	}
	if stream == nil {
		return fmt.Errorf("ERR no such key")
	}

	group := stream.FindGroup(groupName)
	if group == nil {
		sh.lock.Unlock()
		return fmt.Errorf("NOGROUP No such consumer group '%s' for key name '%s'", groupName, key)
	}

	var groupID streamID
	if lastID == "$" {
		groupID = streamID{MS: stream.LastMS, Seq: stream.LastSeq}
	} else {
		var err error
		groupID, err = parseStreamBound(lastID, false)
		if err != nil {
			sh.lock.Unlock()
			return err
		}
	}

	group.LastDeliveredID = formatStreamID(groupID)
	dv.UpdateLastAccessed()
	sh.lock.Unlock()
	return db.recordChange(key, dv)
}

// XReadGroup 从消费者组读取数据
func (db *Database) XReadGroup(groupName, consumerName, key, id string, count int, noAck bool) ([]datastruct.StreamEntry, error) {
	return db.XReadGroupAttempt(groupName, consumerName, key, id, count, noAck, false)
}

// XReadGroupAttempt records the consumer on the first attempt of each command.
// A retry of the same blocked request must not publish another empty read.
func (db *Database) XReadGroupAttempt(groupName, consumerName, key, id string, count int, noAck, retry bool) (_ []datastruct.StreamEntry, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	history := id != ">"
	var startID streamID
	if history {
		var err error
		startID, err = parseStreamCursor(id)
		if err != nil {
			return nil, err
		}
	}
	sh, dv, stream, err := lockExisting[datastruct.Stream](db, key)
	if err != nil {
		return nil, err
	}
	if stream == nil {
		return nil, fmt.Errorf("NOGROUP No such consumer group '%s' for key name '%s'", groupName, key)
	}
	now := time.Now().UnixMilli()

	group := stream.FindGroup(groupName)
	if group == nil {
		sh.lock.Unlock()
		return nil, fmt.Errorf("NOGROUP No such consumer group '%s' for key name '%s'", groupName, key)
	}

	if !history {
		var err error
		startID, err = parseStreamCursor(group.LastDeliveredID)
		if err != nil {
			sh.lock.Unlock()
			return nil, err
		}
	}
	consumer := group.FindConsumer(consumerName)

	// Older versions could persist several PEL rows for one ID. Retain the
	// latest delivery's owner and metadata before applying this delivery.
	pendingByID := make(map[string]int, len(group.Pel))
	pending := group.Pel[:0]
	for _, entry := range group.Pel {
		if index, duplicate := pendingByID[entry.ID]; duplicate {
			if entry.DeliveredAt >= pending[index].DeliveredAt {
				pending[index] = entry
			}
			continue
		}
		pendingByID[entry.ID] = len(pending)
		pending = append(pending, entry)
	}
	legacyPendingChanged := len(pending) != len(group.Pel)
	group.Pel = pending
	pendingLess := func(i, j int) bool {
		a, _ := parseStreamIDString(group.Pel[i].ID)
		b, _ := parseStreamIDString(group.Pel[j].ID)
		return a.Compare(b) < 0
	}
	out := make([]datastruct.StreamEntry, 0)
	if history {
		sort.Slice(group.Pel, pendingLess)
		entriesByID := make(map[string]datastruct.StreamEntry, len(stream.Entries))
		for _, entry := range stream.Entries {
			entriesByID[entry.ID] = entry
		}
		for i := range group.Pel {
			entry := &group.Pel[i]
			entryID, err := parseStreamIDString(entry.ID)
			if err != nil || entry.ConsumerName != consumerName || entryID.Compare(startID) <= 0 {
				continue
			}
			result := datastruct.StreamEntry{ID: strings.Clone(entry.ID)}
			if value, found := entriesByID[entry.ID]; found {
				result.Fields = cloneStreamFields(value.Fields)
				entry.DeliveredAt = now
				entry.DeliveryCount++
			}
			out = append(out, result)
			if count > 0 && len(out) >= count {
				break
			}
		}
	} else {
		out = streamRange(stream, startID, maxStreamID, count, false, true)
		for _, entry := range out {
			if !noAck {
				pending := datastruct.PendingEntry{
					ID:            entry.ID,
					ConsumerName:  strings.Clone(consumerName),
					DeliveredAt:   now,
					DeliveryCount: 1,
				}
				if index, exists := pendingByID[entry.ID]; exists {
					group.Pel[index] = pending
				} else {
					pendingByID[entry.ID] = len(group.Pel)
					group.Pel = append(group.Pel, pending)
				}
			}
			group.LastDeliveredID = entry.ID
		}
		if retry && len(out) == 0 && consumer != nil && !legacyPendingChanged && sort.SliceIsSorted(group.Pel, pendingLess) {
			sh.lock.Unlock()
			return out, nil
		}
		sort.Slice(group.Pel, pendingLess)
	}

	if consumer == nil {
		group.Consumers = append(group.Consumers, datastruct.Consumer{
			Name:     strings.Clone(consumerName),
			SeenTime: now,
		})
	} else {
		consumer.SeenTime = now
	}

	dv.LastAccessedAt = now
	sh.lock.Unlock()
	if err := db.recordChange(key, dv); err != nil {
		return nil, err
	}
	return out, nil
}

// XAck 确认消费组消息
func (db *Database) XAck(key, groupName string, ids []string) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	sh, dv, stream, err := lockExisting[datastruct.Stream](db, key)
	if stream == nil {
		return 0, err
	}
	var acknowledged int64

	group := stream.FindGroup(groupName)
	if group == nil {
		sh.lock.Unlock()
		return 0, nil
	}

	for _, id := range ids {
		if group.RemovePelEntry(id) {
			acknowledged++
		}
	}

	dv.UpdateLastAccessed()
	sh.lock.Unlock()
	if err := db.recordChange(key, dv); err != nil {
		return 0, err
	}
	return acknowledged, nil
}

// XPendingSummary XPENDING 汇总结果
type XPendingSummary struct {
	Total       int64
	StartID     string
	EndID       string
	ConsumerMap map[string]int64
}

// XPendingDetail XPENDING 明细条目
type XPendingDetail struct {
	ID            string
	ConsumerName  string
	IdleMs        int64
	DeliveryCount int64
}

// XPending 获取 PEL 信息
func (db *Database) XPending(key, groupName string, start, end string, count int, consumer string) (interface{}, error) {
	if err := db.lockOpen(); err != nil {
		return nil, err
	}
	defer db.operationMu.Unlock()

	stream, err := borrowValue[datastruct.Stream](db, key)
	if stream == nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	group := stream.FindGroup(groupName)
	if group == nil {
		return nil, nil
	}

	// If no start/end, return summary
	if start == "" && end == "" {
		summary := XPendingSummary{
			Total:       int64(len(group.Pel)),
			ConsumerMap: make(map[string]int64),
		}
		if len(group.Pel) > 0 {
			summary.StartID = group.Pel[0].ID
			summary.EndID = group.Pel[len(group.Pel)-1].ID
		}
		for _, pe := range group.Pel {
			summary.ConsumerMap[pe.ConsumerName]++
		}
		return summary, nil
	}

	// Filter by ID range and consumer
	startID, err := parseStreamIDString(start)
	if err != nil {
		startID = streamID{}
	}
	endID, err := parseStreamIDString(end)
	if err != nil {
		endID = maxStreamID
	}

	details := make([]XPendingDetail, 0)
	for _, pe := range group.Pel {
		if consumer != "" && pe.ConsumerName != consumer {
			continue
		}
		pid, parseErr := parseStreamIDString(pe.ID)
		if parseErr != nil {
			continue
		}
		if pid.Compare(startID) < 0 || pid.Compare(endID) > 0 {
			continue
		}
		details = append(details, XPendingDetail{
			ID:            pe.ID,
			ConsumerName:  pe.ConsumerName,
			IdleMs:        now - pe.DeliveredAt,
			DeliveryCount: pe.DeliveryCount,
		})
		if count > 0 && len(details) >= count {
			break
		}
	}
	return details, nil
}
