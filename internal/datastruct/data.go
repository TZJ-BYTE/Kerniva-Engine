package datastruct

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// 初始化时注册所有可能的类型
func init() {
	// 注册指针类型，确保 gob 解码时还原为指针
	gob.Register(&String{})
	gob.Register(&BytesString{})
	gob.Register(&List{})
	gob.Register(&Hash{})
	gob.Register(&Set{})
	gob.Register(&ZSet{})
	gob.Register(&Stream{})
}

// DataValue 存储的数据值结构
type DataValue struct {
	Value          interface{} // 实际数据
	ExpireTime     int64       // 过期时间戳，0 表示永不过期
	LastAccessedAt int64       // 最后访问时间戳（毫秒），用于 LRU
}

// UpdateLastAccessed 更新最后访问时间
func (dv *DataValue) UpdateLastAccessed() {
	dv.LastAccessedAt = time.Now().UnixMilli()
}

// HashFieldOverhead is the estimated map entry overhead for a hash field.
const HashFieldOverhead = 32

// ApproximateSize 返回估算的内存大小（字节）
func (dv *DataValue) ApproximateSize() int64 {
	size := int64(24) // struct base overhead (approx)

	switch v := dv.Value.(type) {
	case *String:
		size += int64(len(v.Data))
	case *BytesString:
		size += int64(len(v.Data))
	case *List:
		for _, s := range v.Data {
			size += int64(len(s)) + 16 // string header overhead
		}
		size += int64(len(v.Data) * 8) // slice overhead
	case *Hash:
		for k, val := range v.Data {
			size += int64(len(k)) + int64(len(val)) + HashFieldOverhead
		}
	case *Set:
		for k := range v.Data {
			size += int64(len(k)) + 24 // map entry overhead
		}
	case *ZSet:
		for k := range v.Data {
			size += int64(len(k)) + 48 // map entry + float64 overhead
		}
		size += int64(len(v.Scores) * 24) // slice overhead
	case *Stream:
		for i := range v.Entries {
			size += v.Entries[i].ApproximateSize()
		}
		for gi := range v.Groups {
			g := v.Groups[gi]
			size += int64(len(g.Name)) + int64(len(g.LastDeliveredID)) + 64
			for pi := range g.Pel {
				pe := g.Pel[pi]
				size += int64(len(pe.ID)) + int64(len(pe.ConsumerName)) + 32
			}
			size += int64(len(g.Pel) * 40)
			for ci := range g.Consumers {
				size += int64(len(g.Consumers[ci].Name)) + 24
			}
			size += int64(len(g.Consumers) * 16)
		}
		size += int64(len(v.Groups) * 32)
	case string: // 兼容纯字符串 Value
		size += int64(len(v))
	}

	return size
}

// IsExpired 检查是否过期
func (dv *DataValue) IsExpired() bool {
	if dv.ExpireTime == 0 {
		return false
	}
	return time.Now().UnixMilli() > dv.ExpireTime
}

// Serialize 序列化 DataValue
func (dv *DataValue) Serialize() ([]byte, error) {
	if b, ok := dv.serializeV3(); ok {
		return b, nil
	}

	var buf bytes.Buffer
	buf.WriteByte(0x02)
	encoder := gob.NewEncoder(&buf)
	if err := encoder.Encode(dv.ExpireTime); err != nil {
		return nil, err
	}
	if err := encoder.Encode(dv.LastAccessedAt); err != nil {
		return nil, err
	}
	if err := encoder.Encode(&dv.Value); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DeserializeDataValue 反序列化 DataValue
func DeserializeDataValue(data []byte) (*DataValue, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty data")
	}

	buf := bytes.NewBuffer(data)

	prefix, err := buf.ReadByte()
	if err == nil {
		if prefix == 0x03 {
			return deserializeDataValueV3(buf)
		}
		if prefix != 0x01 && prefix != 0x02 {
			buf.UnreadByte()
			prefix = 0x01
		}
	}

	decoder := gob.NewDecoder(buf)

	// 使用对象池
	dv := NewDataValue()

	// 先读取 ExpireTime
	err = decoder.Decode(&dv.ExpireTime)
	if err != nil {
		FreeDataValue(dv) // 失败归还
		return nil, err
	}

	// 根据版本读取 LastAccessedAt
	if prefix == 0x02 {
		err = decoder.Decode(&dv.LastAccessedAt)
		if err != nil {
			FreeDataValue(dv)
			return nil, err
		}
	} else {
		// v1.0 格式，没有 LastAccessedAt
		dv.LastAccessedAt = time.Now().UnixMilli()
	}

	// 再读取 Value - 创建一个空接口来接收
	// Gob 会自动根据注册的类型信息解码为具体类型
	var value interface{}
	err = decoder.Decode(&value)
	if err != nil {
		FreeDataValue(dv) // 失败归还
		return nil, fmt.Errorf("failed to decode value: %w", err)
	}

	dv.Value = value

	return dv, nil
}

func (dv *DataValue) serializeV3() ([]byte, bool) {
	out := make([]byte, 0, 128)
	out = append(out, 0x03)
	out = appendU64(out, uint64(dv.ExpireTime))
	out = appendU64(out, uint64(dv.LastAccessedAt))

	switch v := dv.Value.(type) {
	case *String:
		out = append(out, 1)
		out = appendString(out, v.Data)
		return out, true
	case *BytesString:
		out = append(out, 2)
		out = appendU32(out, uint32(len(v.Data)))
		out = append(out, v.Data...)
		return out, true
	case *List:
		out = append(out, 3)
		out = appendStrings(out, v.Data)
		return out, true
	case *Hash:
		out = append(out, 4)
		if v.Data == nil {
			out = appendU32(out, 0)
			return out, true
		}
		keys := make([]string, 0, len(v.Data))
		for k := range v.Data {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out = appendU32(out, uint32(len(keys)))
		for _, k := range keys {
			val := v.Data[k]
			out = appendString(out, k)
			out = appendString(out, val)
		}
		return out, true
	case *Set:
		out = append(out, 5)
		if v.Data == nil {
			out = appendU32(out, 0)
			return out, true
		}
		members := make([]string, 0, len(v.Data))
		for m := range v.Data {
			members = append(members, m)
		}
		sort.Strings(members)
		out = appendU32(out, uint32(len(members)))
		for _, m := range members {
			out = appendString(out, m)
		}
		return out, true
	case *ZSet:
		out = append(out, 6)
		if v.Data == nil {
			out = appendU32(out, 0)
			return out, true
		}
		members := make([]string, 0, len(v.Data))
		for m := range v.Data {
			members = append(members, m)
		}
		sort.Strings(members)
		out = appendU32(out, uint32(len(members)))
		for _, m := range members {
			score := v.Data[m]
			out = appendString(out, m)
			out = appendU64(out, math.Float64bits(score))
		}
		return out, true
	case *Stream:
		out = append(out, 7)
		out = appendU64(out, v.LastMS)
		out = appendU64(out, v.LastSeq)
		out = appendU32(out, uint32(len(v.Entries)))
		for i := range v.Entries {
			entry := v.Entries[i]
			out = appendString(out, entry.ID)
			out = appendStrings(out, entry.Fields)
		}
		out = appendU32(out, uint32(len(v.Groups)))
		for gi := range v.Groups {
			g := v.Groups[gi]
			out = appendString(out, g.Name)
			out = appendString(out, g.LastDeliveredID)
			out = appendU32(out, uint32(len(g.Pel)))
			for pi := range g.Pel {
				pe := g.Pel[pi]
				out = appendString(out, pe.ID)
				out = appendString(out, pe.ConsumerName)
				out = appendU64(out, uint64(pe.DeliveredAt))
				out = appendU64(out, uint64(pe.DeliveryCount))
			}
			out = appendU32(out, uint32(len(g.Consumers)))
			for ci := range g.Consumers {
				c := g.Consumers[ci]
				out = appendString(out, c.Name)
				out = appendU64(out, uint64(c.SeenTime))
			}
		}
		return out, true
	default:
		return nil, false
	}
}

func appendU32(dst []byte, v uint32) []byte {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], v)
	return append(dst, b[:]...)
}

func appendU64(dst []byte, v uint64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	return append(dst, b[:]...)
}

func appendString(dst []byte, value string) []byte {
	return append(appendU32(dst, uint32(len(value))), value...)
}

func appendStrings(dst []byte, values []string) []byte {
	dst = appendU32(dst, uint32(len(values)))
	for _, value := range values {
		dst = appendString(dst, value)
	}
	return dst
}

func deserializeDataValueV3(buf *bytes.Buffer) (*DataValue, error) {
	data := buf.Bytes()
	pos := 0
	read := func(n int) ([]byte, bool) {
		if n < 0 || n > len(data)-pos {
			return nil, false
		}
		b := data[pos : pos+n]
		pos += n
		return b, true
	}
	readCount := func(minimumEntryBytes int) (int, bool) {
		encoded, ok := read(4)
		if !ok {
			return 0, false
		}
		count := binary.LittleEndian.Uint32(encoded)
		if uint64(count) > uint64((len(data)-pos)/minimumEntryBytes) {
			return 0, false
		}
		return int(count), true
	}
	readBytes := func() ([]byte, bool) {
		length, ok := readCount(1)
		if !ok {
			return nil, false
		}
		return read(length)
	}
	readString := func() (string, bool) {
		value, ok := readBytes()
		return string(value), ok
	}
	readStrings := func() ([]string, bool) {
		count, ok := readCount(4)
		if !ok {
			return nil, false
		}
		values := make([]string, count)
		for i := range values {
			values[i], ok = readString()
			if !ok {
				return nil, false
			}
		}
		return values, true
	}

	b, ok := read(8)
	if !ok {
		return nil, fmt.Errorf("corrupt data")
	}
	expire := int64(binary.LittleEndian.Uint64(b))
	b, ok = read(8)
	if !ok {
		return nil, fmt.Errorf("corrupt data")
	}
	last := int64(binary.LittleEndian.Uint64(b))
	tb, ok := read(1)
	if !ok {
		return nil, fmt.Errorf("corrupt data")
	}
	typ := tb[0]

	var value any

	switch typ {
	case 1:
		s, ok := readString()
		if !ok {
			return nil, fmt.Errorf("corrupt data")
		}
		value = &String{Data: s}
	case 2:
		b, ok := readBytes()
		if !ok {
			return nil, fmt.Errorf("corrupt data")
		}
		out := make([]byte, len(b))
		copy(out, b)
		value = &BytesString{Data: out}
	case 3:
		values, ok := readStrings()
		if !ok {
			return nil, fmt.Errorf("corrupt data")
		}
		value = &List{Data: values}
	case 4:
		cnt, ok := readCount(8)
		if !ok {
			return nil, fmt.Errorf("corrupt data")
		}
		m := make(map[string]string, cnt)
		for i := 0; i < cnt; i++ {
			kb, ok := readString()
			if !ok {
				return nil, fmt.Errorf("corrupt data")
			}
			vb, ok := readString()
			if !ok {
				return nil, fmt.Errorf("corrupt data")
			}
			m[kb] = vb
		}
		value = &Hash{Data: m}
	case 5:
		cnt, ok := readCount(4)
		if !ok {
			return nil, fmt.Errorf("corrupt data")
		}
		m := make(map[string]struct{}, cnt)
		for i := 0; i < cnt; i++ {
			kb, ok := readString()
			if !ok {
				return nil, fmt.Errorf("corrupt data")
			}
			m[kb] = struct{}{}
		}
		value = &Set{Data: m}
	case 6:
		cnt, ok := readCount(12)
		if !ok {
			return nil, fmt.Errorf("corrupt data")
		}
		m := make(map[string]float64, cnt)
		for i := 0; i < cnt; i++ {
			kb, ok := readString()
			if !ok {
				return nil, fmt.Errorf("corrupt data")
			}
			sb, ok := read(8)
			if !ok {
				return nil, fmt.Errorf("corrupt data")
			}
			score := math.Float64frombits(binary.LittleEndian.Uint64(sb))
			m[kb] = score
		}
		value = &ZSet{Data: m, Scores: SortedZSetMembers(m)}
	case 7:
		mb, ok := read(8)
		if !ok {
			return nil, fmt.Errorf("corrupt data")
		}
		sb, ok := read(8)
		if !ok {
			return nil, fmt.Errorf("corrupt data")
		}
		cnt, ok := readCount(8)
		if !ok {
			return nil, fmt.Errorf("corrupt data")
		}
		lastMS := binary.LittleEndian.Uint64(mb)
		lastSeq := binary.LittleEndian.Uint64(sb)
		entries := make([]StreamEntry, 0, cnt)
		for i := 0; i < cnt; i++ {
			ib, ok := readString()
			if !ok {
				return nil, fmt.Errorf("corrupt data")
			}
			fields, ok := readStrings()
			if !ok {
				return nil, fmt.Errorf("corrupt data")
			}
			entries = append(entries, StreamEntry{ID: ib, Fields: fields})
		}
		groups := make([]ConsumerGroup, 0)
		// Older V3 stream values ended immediately after the entries.
		if pos < len(data) {
			gc, ok := readCount(16)
			if !ok {
				return nil, fmt.Errorf("corrupt stream groups")
			}
			groups = make([]ConsumerGroup, 0, gc)
			for gi := 0; gi < gc; gi++ {
				var cg ConsumerGroup
				cg.Name, ok = readString()
				if !ok {
					return nil, fmt.Errorf("corrupt stream group name")
				}
				cg.LastDeliveredID, ok = readString()
				if !ok {
					return nil, fmt.Errorf("corrupt stream group ID")
				}
				pc, ok := readCount(24)
				if !ok {
					return nil, fmt.Errorf("corrupt stream pending entries")
				}
				cg.Pel = make([]PendingEntry, 0, pc)
				for pi := 0; pi < pc; pi++ {
					var pe PendingEntry
					pe.ID, ok = readString()
					if !ok {
						return nil, fmt.Errorf("corrupt stream pending ID")
					}
					pe.ConsumerName, ok = readString()
					if !ok {
						return nil, fmt.Errorf("corrupt stream pending consumer")
					}
					delivered, ok := read(8)
					if !ok {
						return nil, fmt.Errorf("corrupt stream delivery time")
					}
					pe.DeliveredAt = int64(binary.LittleEndian.Uint64(delivered))
					count, ok := read(8)
					if !ok {
						return nil, fmt.Errorf("corrupt stream delivery count")
					}
					pe.DeliveryCount = int64(binary.LittleEndian.Uint64(count))
					cg.Pel = append(cg.Pel, pe)
				}
				cc, ok := readCount(12)
				if !ok {
					return nil, fmt.Errorf("corrupt stream consumers")
				}
				cg.Consumers = make([]Consumer, 0, cc)
				for ci := 0; ci < cc; ci++ {
					var c Consumer
					c.Name, ok = readString()
					if !ok {
						return nil, fmt.Errorf("corrupt stream consumer name")
					}
					seen, ok := read(8)
					if !ok {
						return nil, fmt.Errorf("corrupt stream consumer time")
					}
					c.SeenTime = int64(binary.LittleEndian.Uint64(seen))
					cg.Consumers = append(cg.Consumers, c)
				}
				groups = append(groups, cg)
			}
		}
		value = &Stream{Entries: entries, LastMS: lastMS, LastSeq: lastSeq, Groups: groups}
	default:
		return nil, fmt.Errorf("unknown value type")
	}

	dv := NewDataValue()
	dv.ExpireTime = expire
	dv.LastAccessedAt = last
	dv.Value = value
	buf.Next(pos)
	return dv, nil
}

// String 字符串类型
type String struct {
	Data string
}

type BytesString struct {
	Data []byte
}

// List 列表类型
type List struct {
	Data []string
}

// PushLeft 左侧插入
func (l *List) PushLeft(value string) {
	l.Data = append([]string{value}, l.Data...)
}

// PushRight 右侧插入
func (l *List) PushRight(value string) {
	l.Data = append(l.Data, value)
}

// PopLeft 左侧弹出
func (l *List) PopLeft() (string, bool) {
	if len(l.Data) == 0 {
		return "", false
	}
	value := l.Data[0]
	l.Data = l.Data[1:]
	return value, true
}

// PopRight 右侧弹出
func (l *List) PopRight() (string, bool) {
	if len(l.Data) == 0 {
		return "", false
	}
	value := l.Data[len(l.Data)-1]
	l.Data = l.Data[:len(l.Data)-1]
	return value, true
}

// NormalizeRange resolves inclusive, possibly negative offsets against length.
// An empty window is invalid even when a negative stop precedes the first item.
func NormalizeRange[N int | int64](length, start, stop N) (N, N, bool) {
	if length <= 0 {
		return 0, 0, false
	}
	if start < 0 {
		start += length
	}
	if stop < 0 {
		stop += length
	}
	start = max(start, 0)
	stop = min(stop, length-1)
	if start > stop {
		return 0, 0, false
	}
	return start, stop, true
}

func (l *List) Range(start, stop int) []string {
	lo, hi, ok := NormalizeRange(len(l.Data), start, stop)
	if !ok {
		return []string{}
	}
	return l.Data[lo : hi+1]
}

// Hash 哈希类型
type Hash struct {
	Data map[string]string
}

// Size 返回哈希大小
func (h *Hash) Size() int {
	if h.Data == nil {
		return 0
	}
	return len(h.Data)
}

// Set 集合类型
type Set struct {
	Data map[string]struct{}
}

// Add 添加元素
func (s *Set) Add(member string) bool {
	if s.Data == nil {
		s.Data = make(map[string]struct{})
	}
	if _, exists := s.Data[member]; exists {
		return false
	}
	s.Data[member] = struct{}{}
	return true
}

// Remove 移除元素
func (s *Set) Remove(member string) bool {
	if s.Data == nil {
		return false
	}
	if _, exists := s.Data[member]; !exists {
		return false
	}
	delete(s.Data, member)
	return true
}

// Contains 检查元素是否存在
func (s *Set) Contains(member string) bool {
	if s.Data == nil {
		return false
	}
	_, exists := s.Data[member]
	return exists
}

// Members 返回所有成员
func (s *Set) Members() []string {
	if s.Data == nil {
		return []string{}
	}
	members := make([]string, 0, len(s.Data))
	for member := range s.Data {
		members = append(members, member)
	}
	return members
}

// ZSetMember 有序集合成员
type ZSetMember struct {
	Member string
	Score  float64
}

// ZSet 有序集合类型
type ZSet struct {
	Data   map[string]float64 // member -> score
	Scores []ZSetMember       // 按分数排序的列表
}

// Add 添加元素
func (zs *ZSet) Add(member string, score float64) bool {
	if zs.Data == nil {
		zs.Data = make(map[string]float64)
	}

	previous, exists := zs.Data[member]
	if len(zs.Scores) != len(zs.Data) {
		zs.updateScores()
	}
	if exists && previous == score {
		return false
	}
	index := zs.scoreIndex(member, score)
	if exists {
		old := zs.scoreIndex(member, previous)
		// Search before moving anything. When moving right the old item
		// itself preceded the insertion point. Move only the crossed ranks.
		member = zs.Scores[old].Member
		if index > old {
			index--
			copy(zs.Scores[old:index], zs.Scores[old+1:index+1])
		} else {
			copy(zs.Scores[index+1:old+1], zs.Scores[index:old])
		}
		zs.Scores[index].Score = score
		zs.Scores[index].Member = member
	} else {
		member = strings.Clone(member)
		zs.Scores = slices.Insert(zs.Scores, index, ZSetMember{Member: member, Score: score})
	}
	zs.Data[member] = score
	return !exists
}

// Remove 移除元素
func (zs *ZSet) Remove(member string) bool {
	if zs.Data == nil {
		return false
	}
	score, exists := zs.Data[member]
	if !exists {
		return false
	}
	if len(zs.Scores) != len(zs.Data) {
		zs.updateScores()
	}
	index := zs.scoreIndex(member, score)
	zs.RemoveRange(index, index+1)
	return true
}

// RemoveRange 删除半开区间 [lo, hi)，在移动索引之前读完所有待删成员。
func (zs *ZSet) RemoveRange(lo, hi int) int64 {
	for _, entry := range zs.Scores[lo:hi] {
		delete(zs.Data, entry.Member)
	}
	zs.Scores = slices.Delete(zs.Scores, lo, hi)
	return int64(hi - lo)
}

func (zs *ZSet) scoreIndex(member string, score float64) int {
	return sort.Search(len(zs.Scores), func(i int) bool {
		entry := zs.Scores[i]
		order := cmp.Compare(entry.Score, score)
		return order > 0 || (order == 0 && entry.Member >= member)
	})
}

func (zs *ZSet) Rank(member string) (int, bool) {
	score, ok := zs.Data[member]
	if !ok {
		return 0, false
	}
	return zs.scoreIndex(member, score), true
}

// ScoreRange 把闭区间 [min, max] 转为索引半开区间，同分成员一起选取。
func (zs *ZSet) ScoreRange(min, max float64) (lo, hi int) {
	if !(min <= max) {
		return 0, 0
	}
	lo = sort.Search(len(zs.Scores), func(i int) bool { return zs.Scores[i].Score >= min })
	hi = sort.Search(len(zs.Scores), func(i int) bool { return zs.Scores[i].Score > max })
	return lo, hi
}

// AddMany rebuilds the score index once for an entire command.
func (zs *ZSet) AddMany(entries []ZSetMember) int64 {
	if len(entries) == 1 {
		if zs.Add(entries[0].Member, entries[0].Score) {
			return 1
		}
		return 0
	}
	if zs.Data == nil {
		zs.Data = make(map[string]float64, len(entries))
	}
	var added int64
	for _, entry := range entries {
		if _, exists := zs.Data[entry.Member]; !exists {
			added++
		}
		zs.Data[strings.Clone(entry.Member)] = entry.Score
	}
	zs.updateScores()
	return added
}

// Score 获取元素的分数
func (zs *ZSet) Score(member string) (float64, bool) {
	if zs.Data == nil {
		return 0, false
	}
	score, exists := zs.Data[member]
	return score, exists
}

// updateScores 更新排序列表
func (zs *ZSet) updateScores() {
	zs.Scores = SortedZSetMembers(zs.Data)
}

// SortedZSetMembers 为批量写入、恢复和集合运算使用同一排序规则。
func SortedZSetMembers(values map[string]float64) []ZSetMember {
	result := make([]ZSetMember, 0, len(values))
	for member, score := range values {
		result = append(result, ZSetMember{Member: member, Score: score})
	}
	slices.SortFunc(result, func(a, b ZSetMember) int {
		if order := cmp.Compare(a.Score, b.Score); order != 0 {
			return order
		}
		return cmp.Compare(a.Member, b.Member)
	})
	return result
}

// StreamEntry Stream 条目
type StreamEntry struct {
	ID     string
	Fields []string
}

// ApproximateSize includes the overhead charged for a resident entry.
func (e StreamEntry) ApproximateSize() int64 {
	size := int64(len(e.ID)) + 32 + 48
	for _, field := range e.Fields {
		size += int64(len(field)) + 16 + 8
	}
	return size
}

// Stream Stream 类型
type Stream struct {
	Entries []StreamEntry
	LastMS  uint64
	LastSeq uint64
	Groups  []ConsumerGroup
	ordered bool
}

type StreamID struct {
	MS, Seq uint64
}

func (id StreamID) Compare(other StreamID) int {
	if id.MS != other.MS {
		return cmp.Compare(id.MS, other.MS)
	}
	return cmp.Compare(id.Seq, other.Seq)
}

func ParseStreamID(raw string) (StreamID, bool) {
	ms, seq, ok := strings.Cut(raw, "-")
	if !ok {
		return StreamID{}, false
	}
	m, errM := strconv.ParseUint(ms, 10, 64)
	q, errQ := strconv.ParseUint(seq, 10, 64)
	return StreamID{MS: m, Seq: q}, errM == nil && errQ == nil
}

// OrderedIDs verifies imported streams once under the exclusive operation lock.
// Deletions keep a subsequence, and XADD only appends IDs above LastMS-LastSeq.
// An inconsistent last ID would invalidate that guarantee on the next append.
func (s *Stream) OrderedIDs() bool {
	if s.ordered {
		return true
	}
	var previous StreamID
	for i, entry := range s.Entries {
		id, ok := ParseStreamID(entry.ID)
		if !ok || (i > 0 && id.Compare(previous) <= 0) {
			return false
		}
		previous = id
	}
	s.ordered = previous.Compare(StreamID{MS: s.LastMS, Seq: s.LastSeq}) <= 0
	return s.ordered
}

// ConsumerGroup 消费者组
type ConsumerGroup struct {
	Name            string
	LastDeliveredID string
	Pel             []PendingEntry
	Consumers       []Consumer
}

// PendingEntry PEL 条目（待确认消息）
type PendingEntry struct {
	ID            string
	ConsumerName  string
	DeliveredAt   int64
	DeliveryCount int64
}

// Consumer 消费者
type Consumer struct {
	Name     string
	SeenTime int64
}

// FindGroup 查找消费者组
func (s *Stream) FindGroup(name string) *ConsumerGroup {
	for i := range s.Groups {
		if s.Groups[i].Name == name {
			return &s.Groups[i]
		}
	}
	return nil
}

// FindConsumer 在组内查找消费者
func (g *ConsumerGroup) FindConsumer(name string) *Consumer {
	for i := range g.Consumers {
		if g.Consumers[i].Name == name {
			return &g.Consumers[i]
		}
	}
	return nil
}

// FindPelEntry 在 PEL 中查找条目
func (g *ConsumerGroup) FindPelEntry(id string) *PendingEntry {
	for i := range g.Pel {
		if g.Pel[i].ID == id {
			return &g.Pel[i]
		}
	}
	return nil
}

// RemovePelEntry 从 PEL 中移除指定条目
func (g *ConsumerGroup) RemovePelEntry(id string) bool {
	for i := range g.Pel {
		if g.Pel[i].ID == id {
			g.Pel = append(g.Pel[:i], g.Pel[i+1:]...)
			return true
		}
	}
	return false
}
