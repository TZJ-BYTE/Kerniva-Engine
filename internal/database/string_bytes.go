package database

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
	"github.com/TZJ-BYTE/Kerniva/internal/writetrace"
)

// putString copies caller-owned bytes while the shard is write-locked.
// The caller owns admission, accounting, persistence and notification.
func (sh *shard) putString(key string, dv *datastruct.DataValue, data []byte, deadline, now int64) *datastruct.DataValue {
	if dv == nil {
		if sh.data == nil {
			sh.data = make(map[string]*datastruct.DataValue)
		}
		dv = &datastruct.DataValue{}
		sh.data[strings.Clone(key)] = dv
	}
	replaceStringBytes(dv, data)
	dv.ExpireTime = deadline
	dv.LastAccessedAt = now
	return dv
}

func replaceStringBytes(dv *datastruct.DataValue, data []byte) {
	if b, ok := dv.Value.(*datastruct.BytesString); ok {
		b.Data = append(b.Data[:0], data...)
	} else {
		dv.Value = &datastruct.BytesString{Data: append([]byte(nil), data...)}
	}
}

func (db *Database) SetStringBytesWithOptions(key, value []byte, ttlMs int64, keepTTL bool, nx bool, xx bool) (_ bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.setStringBytesWithExpiryOptionsLocked(key, value, ttlMs, 0, keepTTL, nx, xx)
}

func (db *Database) setStringBytesWithExpiryOptionsLocked(key, value []byte, ttlMs int64, expireAtMs int64, keepTTL bool, nx bool, xx bool) (bool, error) {
	if nx && xx {
		return false, fmt.Errorf("ERR syntax error")
	}
	if keepTTL && (ttlMs != 0 || expireAtMs != 0) {
		return false, fmt.Errorf("ERR syntax error")
	}
	if ttlMs != 0 && expireAtMs != 0 {
		return false, fmt.Errorf("ERR syntax error")
	}
	if err := db.checkMemoryLimit(); err != nil {
		return false, err
	}

	k := bytesToString(key)
	db.getLiveValue(k)
	shard := db.getShard(k)
	nowMs := time.Now().UnixMilli()
	expireAt := expireAtMs
	if ttlMs > 0 {
		var err error
		expireAt, err = relativeExpiry(nowMs, ttlMs)
		if err != nil {
			return false, err
		}
	}

	shard.lock.Lock()
	cur := shard.data[k]
	if cur != nil && cur.IsExpired() {
		delete(shard.data, k)
		cur = nil
	}
	if nx && cur != nil || xx && cur == nil {
		shard.lock.Unlock()
		return false, nil
	}
	if keepTTL && cur != nil {
		expireAt = cur.ExpireTime
	}
	dv := shard.putString(k, cur, value, expireAt, nowMs)
	shard.lock.Unlock()
	return true, db.recordChange(k, dv)
}

// checkedInteger handles subtraction directly: -MinInt64 cannot be represented.
func checkedInteger(current, delta int64, subtract bool) (int64, bool) {
	if subtract {
		if delta > 0 && current < math.MinInt64+delta || delta < 0 && current > math.MaxInt64+delta {
			return 0, false
		}
		return current - delta, true
	}
	if delta > 0 && current > math.MaxInt64-delta || delta < 0 && current < math.MinInt64-delta {
		return 0, false
	}
	return current + delta, true
}

// updateNumber validates and formats before overwriting any bytes. The
// formatter can run twice if growth needs eviction or transaction rollback.
func (db *Database) updateNumber(key []byte, format func(string, bool) (string, error)) (err error) {
	if err = db.lockOpen(); err != nil {
		return err
	}
	defer db.operationMu.Unlock()
	k := bytesToString(key)
	if db.tryUpdateResident(k, func(dv *datastruct.DataValue, room int64) (int64, bool) {
		data, _, err := stringBytesView(dv)
		if err != nil {
			return 0, false
		}
		next, err := format(bytesToString(data), true)
		delta := int64(len(next)) - int64(len(data))
		if err != nil || delta > room {
			return 0, false
		}
		replaceStringBytes(dv, stringToBytesRO(next))
		return delta, true
	}) {
		return nil
	}

	db.beginMutation()
	defer func() { err = db.finishMutation(err) }()
	if err := db.checkMemoryLimit(); err != nil {
		return err
	}
	data, found, err := db.borrowStringBytes(key)
	if err != nil {
		return err
	}
	next, err := format(bytesToString(data), found)
	if err != nil {
		return err
	}
	sh := db.getShard(k)
	sh.lock.Lock()
	dv := sh.data[k]
	var deadline int64
	if dv != nil {
		deadline = dv.ExpireTime
	}
	dv = sh.putString(k, dv, stringToBytesRO(next), deadline, time.Now().UnixMilli())
	sh.lock.Unlock()
	return db.recordChange(k, dv)
}

func (db *Database) changeStringInteger(key []byte, delta int64, subtract bool) (int64, error) {
	var out int64
	err := db.updateNumber(key, func(data string, exists bool) (string, error) {
		var current int64
		if exists {
			n, err := strconv.ParseInt(data, 10, 64)
			if err != nil {
				return "", fmt.Errorf("ERR value is not an integer or out of range")
			}
			current = n
		}
		var ok bool
		out, ok = checkedInteger(current, delta, subtract)
		if !ok {
			return "", fmt.Errorf("ERR increment or decrement would overflow")
		}
		return strconv.FormatInt(out, 10), nil
	})
	return out, err
}

func (db *Database) AppendStringBytes(key, suffix []byte) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if err := db.checkMemoryLimit(); err != nil {
		return 0, err
	}

	k := bytesToString(key)
	db.getLiveValue(k)

	shard := db.getShard(k)
	nowMs := time.Now().UnixMilli()

	var dv *datastruct.DataValue

	shard.lock.Lock()
	if shard.data == nil {
		shard.data = make(map[string]*datastruct.DataValue)
	}

	cur, exists := shard.data[k]
	if exists && cur != nil && !cur.IsExpired() {
		switch vv := cur.Value.(type) {
		case *datastruct.BytesString:
			vv.Data = append(vv.Data, suffix...)
		case *datastruct.String:
			b := make([]byte, 0, len(vv.Data)+len(suffix))
			b = append(b, vv.Data...)
			b = append(b, suffix...)
			cur.Value = &datastruct.BytesString{Data: b}
		default:
			shard.lock.Unlock()
			return 0, errWrongType
		}
		cur.LastAccessedAt = nowMs
		dv = cur
	} else {
		b := make([]byte, len(suffix))
		copy(b, suffix)
		dv = &datastruct.DataValue{
			Value:          &datastruct.BytesString{Data: b},
			ExpireTime:     0,
			LastAccessedAt: nowMs,
		}
		shard.data[strings.Clone(k)] = dv
	}
	shard.lock.Unlock()

	if err := db.recordChange(k, dv); err != nil {
		return 0, err
	}
	return int64(len(dv.Value.(*datastruct.BytesString).Data)), nil
}

func (db *Database) StrLen(key []byte) (int64, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()

	b, _, err := db.borrowStringBytes(key)
	return int64(len(b)), err
}

func (db *Database) IncrByFloatStringBytes(key []byte, delta float64) (string, error) {
	var out string
	err := db.updateNumber(key, func(data string, exists bool) (string, error) {
		sum := delta
		if exists {
			current, err := strconv.ParseFloat(data, 64)
			if err != nil {
				return "", fmt.Errorf("ERR value is not a valid float")
			}
			sum = current + delta
		}
		if math.IsNaN(sum) || math.IsInf(sum, 0) {
			return "", fmt.Errorf("ERR increment would produce NaN or Infinity")
		}
		out = strconv.FormatFloat(sum, 'f', -1, 64)
		return out, nil
	})
	return out, err
}

func (db *Database) GetRangeStringBytes(key []byte, start, end int) (string, error) {
	if err := db.lockOpen(); err != nil {
		return "", err
	}
	defer db.operationMu.Unlock()

	b, ok, err := db.borrowStringBytes(key)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", nil
	}
	length := len(b)
	lo, hi, ok := datastruct.NormalizeRange(length, start, end)
	if !ok {
		return "", nil
	}
	return string(b[lo : hi+1]), nil
}

func (db *Database) SetRangeStringBytes(key []byte, offset int, value []byte) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if offset < 0 {
		return 0, fmt.Errorf("ERR offset is out of range")
	}
	if len(value) == 0 {
		b, _, err := db.borrowStringBytes(key)
		return int64(len(b)), err
	}
	length, err := db.editStringBytesLocked(key, uint64(offset)+uint64(len(value)), func(data []byte) {
		copy(data[offset:], value)
	})
	return int64(length), err
}

func (db *Database) GetBitStringBytes(key []byte, offset int64) (int64, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()

	if offset < 0 {
		return 0, fmt.Errorf("ERR bit offset is not an integer or out of range")
	}
	b, ok, err := db.borrowStringBytes(key)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	byteIndex := offset / 8
	if byteIndex >= int64(len(b)) {
		return 0, nil
	}
	bitIndex := 7 - uint(offset%8)
	if b[byteIndex]&(1<<bitIndex) != 0 {
		return 1, nil
	}
	return 0, nil
}

func (db *Database) SetBitStringBytes(key []byte, offset int64, bit int) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if offset < 0 {
		return 0, fmt.Errorf("ERR bit offset is not an integer or out of range")
	}
	if bit != 0 && bit != 1 {
		return 0, fmt.Errorf("ERR bit is not an integer or out of range")
	}
	byteIndex := offset / 8
	mask := byte(1 << (7 - uint(offset%8)))
	var oldBit int64
	_, err = db.editStringBytesLocked(key, uint64(byteIndex)+1, func(data []byte) {
		if data[byteIndex]&mask != 0 {
			oldBit = 1
		}
		if bit == 1 {
			data[byteIndex] |= mask
		} else {
			data[byteIndex] &^= mask
		}
	})
	if err != nil {
		return 0, err
	}
	return oldBit, nil
}

func (db *Database) editStringBytesLocked(key []byte, minLength uint64, edit func([]byte)) (int, error) {
	if err := db.checkMemoryLimit(); err != nil {
		return 0, err
	}

	k := bytesToString(key)
	db.getLiveValue(k)
	shard := db.getShard(k)
	now := time.Now().UnixMilli()
	shard.lock.Lock()
	dv := shard.data[k]
	var oldData []byte
	var oldString string
	if dv != nil && !dv.IsExpired() {
		switch value := dv.Value.(type) {
		case *datastruct.BytesString:
			oldData = value.Data
		case *datastruct.String:
			oldString = value.Data
		default:
			shard.lock.Unlock()
			return 0, errWrongType
		}
	} else {
		dv = nil
	}

	if minLength > math.MaxInt {
		shard.lock.Unlock()
		return 0, fmt.Errorf("ERR offset is out of range")
	}
	length := max(int(minLength), len(oldData), len(oldString))
	// The edited key alone must fit before reserving a potentially large slice.
	base := (&datastruct.DataValue{}).ApproximateSize()
	room := db.maxMemory - int64(len(k))
	if room < base || int64(length) > room-base {
		shard.lock.Unlock()
		return 0, fmt.Errorf("OOM command not allowed when used memory exceeds 'maxmemory'")
	}
	data := make([]byte, length)
	copy(data, oldData)
	copy(data, oldString)
	edit(data)

	if dv == nil {
		if shard.data == nil {
			shard.data = make(map[string]*datastruct.DataValue)
		}
		dv = &datastruct.DataValue{}
		shard.data[strings.Clone(k)] = dv
	}
	dv.Value = &datastruct.BytesString{Data: data}
	dv.LastAccessedAt = now
	shard.lock.Unlock()

	if err := db.recordChange(k, dv); err != nil {
		return 0, err
	}
	return length, nil
}

func (db *Database) BitCountStringBytes(key []byte, start, end *int) (int64, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()

	b, ok, err := db.borrowStringBytes(key)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	if start != nil && end != nil {
		lo, hi, ok := datastruct.NormalizeRange(len(b), *start, *end)
		if !ok {
			return 0, nil
		}
		b = b[lo : hi+1]
	}
	var count int64
	for len(b) >= 8 {
		count += int64(bits.OnesCount64(binary.LittleEndian.Uint64(b)))
		b = b[8:]
	}
	for _, by := range b {
		count += int64(bits.OnesCount8(by))
	}
	return count, nil
}

func (db *Database) BitOpStringBytes(op string, destKey []byte, sourceKeys [][]byte) (_ int64, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)

	if len(sourceKeys) == 0 {
		return 0, fmt.Errorf("ERR wrong number of arguments for 'bitop' command")
	}

	switch op {
	case "AND", "OR", "XOR":
	case "NOT":
		if len(sourceKeys) != 1 {
			return 0, fmt.Errorf("ERR BITOP NOT must be called with a single source key")
		}
	default:
		return 0, fmt.Errorf("ERR syntax error")
	}

	sources := make([][]byte, len(sourceKeys))
	maxLen := 0
	for i := range sourceKeys {
		data, ok, err := db.borrowStringBytes(sourceKeys[i])
		if err != nil {
			return 0, err
		}
		if ok {
			sources[i] = data
			if len(data) > maxLen {
				maxLen = len(data)
			}
		}
	}

	// Build into independent storage before replacing a possibly aliased key.
	result := make([]byte, maxLen)
	switch op {
	case "AND":
		common := maxLen
		for _, source := range sources {
			common = min(common, len(source))
		}
		copy(result, sources[0][:common])
		for _, source := range sources[1:] {
			for i, b := range source[:common] {
				result[i] &= b
			}
		}
	case "OR":
		for _, source := range sources {
			for i, b := range source {
				result[i] |= b
			}
		}
	case "XOR":
		for _, source := range sources {
			for i, b := range source {
				result[i] ^= b
			}
		}
	case "NOT":
		for i, b := range sources[0] {
			result[i] = ^b
		}
	}
	if err := db.storeOwnedValue(bytesToString(destKey), &datastruct.DataValue{
		Value:          &datastruct.BytesString{Data: result},
		LastAccessedAt: time.Now().UnixMilli(),
	}); err != nil {
		return 0, err
	}
	return int64(len(result)), nil
}

func (db *Database) BitPosStringBytes(key []byte, bit int, start, end *int64, mode string) (int64, error) {
	if err := db.lockOpen(); err != nil {
		return 0, err
	}
	defer db.operationMu.Unlock()

	if bit != 0 && bit != 1 {
		return 0, fmt.Errorf("ERR bit is not an integer or out of range")
	}

	data, ok, err := db.borrowStringBytes(key)
	if err != nil {
		return 0, err
	}
	if !ok || len(data) == 0 {
		if bit == 0 && start == nil && end == nil {
			return 0, nil
		}
		return -1, nil
	}

	unit := strings.ToUpper(mode)
	if unit == "" {
		unit = "BYTE"
	}
	if unit != "BYTE" && unit != "BIT" {
		return 0, fmt.Errorf("ERR syntax error")
	}

	width := int64(1)
	if unit == "BYTE" {
		width = 8
	}
	totalBits := int64(len(data)) * 8
	lo, hi := int64(0), totalBits/width-1
	if start != nil {
		lo = *start
	}
	if end != nil {
		hi = *end
	}
	lo, hi, ok = datastruct.NormalizeRange(totalBits/width, lo, hi)
	if !ok {
		return -1, nil
	}

	// RESP numbers the most significant bit first. Scan whole words when
	// aligned and handle the first and last partial words one bit at a time.
	limit := (hi + 1) * width
	for pos := lo * width; pos < limit; {
		if pos%8 == 0 && limit-pos >= 64 {
			word := binary.BigEndian.Uint64(data[pos/8:])
			if bit == 0 {
				word = ^word
			}
			if word != 0 {
				return pos + int64(bits.LeadingZeros64(word)), nil
			}
			pos += 64
			continue
		}
		if int((data[pos/8]>>(7-uint(pos%8)))&1) == bit {
			return pos, nil
		}
		pos++
	}
	if bit == 0 && start == nil && end == nil {
		return totalBits, nil
	}
	return -1, nil
}

func (db *Database) SetStringBytes(key, value []byte) error {
	return db.SetStringBytesTraced(key, value, nil)
}

// SetStringBytesTraced executes plain SET with an optional primary timing record.
func (db *Database) SetStringBytesTraced(key, value []byte, row *writetrace.Request) (err error) {
	k := bytesToString(key)
	stripe := db.beginSetOperation(k)
	if row != nil {
		row.KeyLock = row.Stamp()
	}
	if stripe != nil && db.hasPersistence() && !db.closed {
		handled, writeErr := db.setPersistentString(key, value, row)
		if handled {
			db.endKeyOperation(stripe, true)
			return writeErr
		}
		// Fall back only after releasing both lower-level locks. Another
		// command may change the key before the exclusive path rechecks it.
		db.endKeyOperation(stripe, true)
		db.operationMu.Lock()
		stripe = nil
		if row != nil {
			row.KeyLock = row.Stamp()
		}
	}
	defer db.endKeyOperation(stripe, true)
	if db.closed {
		err = errDatabaseClosed
		return
	}
	if stripe != nil {
		return db.setMemoryString(key, value)
	}

	db.beginMutation()
	db.mutation.trace = row
	defer func() {
		err = db.finishMutation(err)
	}()

	if err := db.checkMemoryLimit(); err != nil {
		return err
	}
	sh := db.getShard(k)
	sh.lock.Lock()
	dv := sh.putString(k, sh.data[k], value, 0, time.Now().UnixMilli())
	sh.lock.Unlock()
	return db.recordChange(k, dv)
}

func (db *Database) SetStringBytesWithExpiryOptions(key, value []byte, ttlMs int64, expireAtMs int64, keepTTL bool, nx bool, xx bool) (result0 bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.setStringBytesWithExpiryOptionsLocked(key, value, ttlMs, expireAtMs, keepTTL, nx, xx)
}

func (db *Database) IncrStringBytes(key []byte) (int64, error) {
	return db.IncrByStringBytes(key, 1)
}

func (db *Database) IncrByStringBytes(key []byte, delta int64) (int64, error) {
	return db.changeStringInteger(key, delta, false)
}

func (db *Database) DecrStringBytes(key []byte) (int64, error) {
	return db.DecrByStringBytes(key, 1)
}

func (db *Database) DecrByStringBytes(key []byte, delta int64) (int64, error) {
	return db.changeStringInteger(key, delta, true)
}
