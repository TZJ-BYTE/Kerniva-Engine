package database

import (
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TZJ-BYTE/Kerniva/config"
	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
	"github.com/TZJ-BYTE/Kerniva/internal/golog"
)

func init() {
	rand.Seed(time.Now().UnixNano())
}

// DatabaseType 数据库类型
type DatabaseType int

const (
	// MemoryOnly 纯内存模式（默认）
	MemoryOnly DatabaseType = iota
	// Persistent 使用 Go 写前日志
	Persistent
)

const (
	// ShardCount 分段锁数量
	ShardCount = 256
)

// DatabaseConfig 数据库配置
type DatabaseConfig struct {
	Type              DatabaseType
	DataDir           string
	GoLogSegmentBytes uint64
	GoLogSegmentAge   time.Duration
	GoLogGroupMax     int
	Durability        string
	MaxMemory         int64
	MaxMemoryPolicy   string
}

// shard 分段结构
type shard struct {
	data map[string]*datastruct.DataValue
	lock sync.RWMutex
}

// Database 数据库结构
type Database struct {
	// Keep this atomic counter first for 64-bit alignment on 32-bit targets.
	usedMemory int64

	gate        executionGate
	scriptCache ScriptCache
	manager     *DBManager
	operationMu sync.RWMutex
	hotLocks    [ShardCount]sync.RWMutex
	// Each hot lock protects its pending entries. Only durable string writes
	// allocate entries, and same-key callers wait for publication or failure.
	pendingStringWrites [ShardCount]map[string]chan struct{}
	mutation            *mutationState
	closed              bool
	changeMu            sync.Mutex
	changeCh            chan struct{}
	id                  int
	shards              [ShardCount]shard
	versions            [ShardCount]keyVersionShard
	modEpoch            atomic.Uint64

	// Go 写前日志（可选）
	goLog                *golog.Writer
	writeBatch           func([]golog.WriteOp) error
	config               *DatabaseConfig
	persistenceLastError atomic.Value

	// 内存管理
	pendingMemory  atomic.Int64
	maxMemory      int64  // 最大内存限制（字节）
	evictionPolicy string // 淘汰策略

	expireMu     sync.Mutex
	expireStop   chan struct{}
	expireWG     sync.WaitGroup
	expireClosed bool

	expireRuns          atomic.Uint64
	expireScanned       atomic.Uint64
	expireExpired       atomic.Uint64
	expireDurationNanos atomic.Uint64
}

// DefaultDatabaseConfig 返回默认配置
func DefaultDatabaseConfig() *DatabaseConfig {
	return &DatabaseConfig{Type: MemoryOnly}
}

// NewDatabase 创建新数据库（使用默认配置，纯内存）
func NewDatabase(id int) *Database {
	return newResidentDatabase(id, DefaultDatabaseConfig())
}

// NewDatabaseWithConfig 使用配置创建数据库
func NewDatabaseWithConfig(id int, dbConfig *DatabaseConfig) (*Database, error) {
	if dbConfig == nil {
		dbConfig = DefaultDatabaseConfig()
	}
	db := newResidentDatabase(id, dbConfig)

	if dbConfig.Type == Persistent {
		if dbConfig.DataDir == "" {
			return nil, fmt.Errorf("data directory is required for persistence mode")
		}
		if err := db.openGoLog(db.restoreGoLogEntry); err != nil {
			return nil, err
		}
	}

	return db, nil
}

func newResidentDatabase(id int, cfg *DatabaseConfig) *Database {
	defaults := config.DefaultConfig()
	db := &Database{id: id, config: cfg, maxMemory: defaults.MaxMemory, evictionPolicy: defaults.MaxMemoryPolicy}
	db.gate.order = nextExecutionGateID.Add(1)
	if cfg.MaxMemory > 0 {
		db.maxMemory = cfg.MaxMemory
	}
	if cfg.MaxMemoryPolicy != "" {
		db.evictionPolicy = cfg.MaxMemoryPolicy
	}
	return db
}

func (db *Database) StartExpireCleaner() {
	db.expireMu.Lock()
	defer db.expireMu.Unlock()
	if db.expireClosed || db.expireStop != nil {
		return
	}
	ch := make(chan struct{})
	db.expireWG.Add(1)
	db.expireStop = ch
	go func() {
		defer db.expireWG.Done()
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				start := time.Now()
				db.expireRuns.Add(1)
				scanned, expired := db.expireSample(time.Now().UnixMilli(), 64)
				db.expireScanned.Add(uint64(scanned))
				db.expireExpired.Add(uint64(expired))
				db.expireDurationNanos.Add(uint64(time.Since(start).Nanoseconds()))
			case <-ch:
				return
			}
		}
	}()
}

func (db *Database) StopExpireCleaner() {
	db.expireMu.Lock()
	defer db.expireMu.Unlock()
	db.stopExpireCleanerLocked()
}

func (db *Database) stopExpireCleanerLocked() {
	if db.expireStop == nil {
		return
	}
	close(db.expireStop)
	db.expireStop = nil
	db.expireWG.Wait()
}

func (db *Database) expireSample(nowMs int64, samples int) (scanned int, expired int) {
	gate := db.executionGate()
	if !gate.TryRLock() {
		return
	}
	defer gate.RUnlock()
	// Expiration is best effort. A queued RWMutex writer would stop new hot
	// readers while an unrelated durable write holds the lifecycle read lock.
	if !db.operationMu.TryLock() {
		return
	}
	defer db.operationMu.Unlock()
	if db.closed {
		return
	}
	db.beginMutation()
	defer func() {
		if db.finishMutation(nil) != nil {
			expired = 0
		}
	}()
	for i := 0; i < samples; i++ {
		shard := &db.shards[rand.Intn(ShardCount)]
		shard.lock.RLock()
		var k string
		var v *datastruct.DataValue
		for kk, vv := range shard.data {
			k = kk
			v = vv
			break
		}
		shard.lock.RUnlock()
		if v == nil {
			continue
		}
		scanned++
		if v.ExpireTime > 0 && nowMs > v.ExpireTime {
			if db.deleteLocked(k) {
				expired++
			}
		}
	}
	return scanned, expired
}

// getShardIndex 获取分段索引
func getShardIndex(key string) int {
	h := fnv.New32a()
	h.Write(stringToBytesRO(key))
	return int(h.Sum32() % ShardCount)
}

// getShard 获取 key 对应的 shard
func (db *Database) getShard(key string) *shard {
	sh := &db.shards[getShardIndex(key)]
	if db.mutation != nil {
		db.captureMemoryValue(key, sh)
	}
	return sh
}

func deserializeDataValue(data []byte) (*datastruct.DataValue, error) {
	return datastruct.DeserializeDataValue(data)
}

// updateMemoryUsage 更新内存使用量
func (db *Database) updateMemoryUsage(delta int64) {
	atomic.AddInt64(&db.usedMemory, delta)
}

func (db *Database) persistenceDurability() string {
	if db == nil || db.config == nil || db.config.Durability == "" {
		return "sync"
	}
	return strings.ToLower(db.config.Durability)
}

func (db *Database) recordPersistenceError(err error) {
	if err == nil {
		return
	}
	db.persistenceLastError.Store(err.Error())
}

// checkMemoryLimit attempts eviction before a write and reports the used memory if it fails.
func (db *Database) checkMemoryLimit() error {
	if db.evictIfNeeded() {
		return nil
	}
	return fmt.Errorf("OOM command not allowed when used memory (%d) > 'maxmemory' (%d)", atomic.LoadInt64(&db.usedMemory), db.maxMemory)
}

// evictIfNeeded 检查内存是否超限并尝试淘汰
func (db *Database) evictIfNeeded() bool {
	if db.evictionPolicy == "noeviction" {
		// 如果策略是不淘汰，检查是否超限
		return atomic.LoadInt64(&db.usedMemory) <= db.maxMemory
	}

	for atomic.LoadInt64(&db.usedMemory) > db.maxMemory {
		// 尝试淘汰一个 key
		if !db.evictOneKey() {
			// 如果无法淘汰任何 key（例如数据库为空，或者 volatile 策略下没有过期 key）
			return false
		}
	}
	return true
}

// evictOneKey 尝试淘汰一个 key
func (db *Database) evictOneKey() bool {
	// 尝试多次随机选择 shard，以应对数据稀疏的情况
	startShard := rand.Intn(ShardCount)
	for i := 0; i < ShardCount; i++ {
		shardIdx := (startShard + i) % ShardCount
		shard := &db.shards[shardIdx]

		shard.lock.RLock()
		// 如果 shard 为空，尝试下一个
		if len(shard.data) == 0 {
			shard.lock.RUnlock()
			continue
		}
		// fmt.Printf("Sampling shard %d with %d keys\n", shardIdx, len(shard.data))

		// 采样
		var bestKey string
		found := false
		bestScore := int64(math.MinInt64)

		samples := 5
		count := 0

		for key, val := range shard.data {
			if db.mutation != nil {
				if _, changed := db.mutation.versions[key]; changed {
					continue
				}
			}
			if val == nil {
				continue
			}
			score := int64(math.MinInt64)

			switch db.evictionPolicy {
			case "allkeys-lru":
				// LRU: 越久未访问 (LastAccessedAt 越小)，分数越高
				// Score = MaxInt64 - LastAccessedAt
				// 为了方便比较，我们直接找 LastAccessedAt 最小的
				score = ^val.LastAccessedAt // 取反，越小的值变成越大的值

			case "volatile-lru":
				if val.ExpireTime > 0 {
					score = ^val.LastAccessedAt
				}

			case "allkeys-random":
				score = 1 // 只要找到就可以

			case "volatile-random":
				if val.ExpireTime > 0 {
					score = 1
				}
			}

			if score > bestScore {
				bestKey = key
				found = true
				bestScore = score
			}

			count++
			if count >= samples {
				break
			}
		}
		shard.lock.RUnlock()

		if found {
			// 执行删除
			db.deleteLocked(bestKey)
			return true
		}
	}

	return false
}

// storeOwnedValue installs a private value inside a mutation. A caller
// accepting external data must copy it first, as Set does.
func (db *Database) storeOwnedValue(key string, value *datastruct.DataValue) error {
	if err := db.checkMemoryLimit(); err != nil {
		return err
	}
	sh := db.getShard(key)
	sh.lock.Lock()
	if sh.data == nil {
		sh.data = make(map[string]*datastruct.DataValue)
	}
	sh.data[strings.Clone(key)] = value
	sh.lock.Unlock()
	return db.recordChange(key, value)
}

func (db *Database) deleteWithErrorLocked(key string) (bool, error) {
	_, exists := db.getLiveValue(key)

	shard := db.getShard(key)
	shard.lock.Lock()
	if val := shard.data[key]; val != nil {
		delete(shard.data, key)
		memDelta := int64(len(key)) + val.ApproximateSize()
		db.updateMemoryUsage(-memDelta)
	}
	shard.lock.Unlock()

	if err := db.persistenceDelete(key); err != nil {
		return exists, err
	}
	if exists {
		db.BumpKeyVersions(key)
	}
	return exists, nil
}

func (db *Database) deleteLocked(key string) bool {
	ok, _ := db.deleteWithErrorLocked(key)
	return ok
}

// Exists 检查键是否存在
func (db *Database) existsLocked(key string) bool {
	_, exists := db.getLiveValue(key)
	return exists
}

// Keys 返回所有键
func (db *Database) keysLocked() []string {
	keys := make([]string, 0)

	for i := 0; i < ShardCount; i++ {
		shard := &db.shards[i]
		shard.lock.RLock()
		for key, value := range shard.data {
			if value != nil && !value.IsExpired() {
				keys = append(keys, key)
			}
		}
		shard.lock.RUnlock()
	}

	return keys
}

// Size 返回数据库大小
func (db *Database) Size() int {
	if db.lockOpen() != nil {
		return 0
	}
	defer db.operationMu.Unlock()

	count := 0
	for i := 0; i < ShardCount; i++ {
		shard := &db.shards[i]
		shard.lock.RLock()
		for _, value := range shard.data {
			if value != nil && !value.IsExpired() {
				count++
			}
		}
		shard.lock.RUnlock()
	}

	return count
}

// Clear 清空数据库
func (db *Database) Clear() error {
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	if db.closed {
		return errDatabaseClosed
	}
	if err := db.persistenceReset(); err != nil {
		return err
	}
	for i := 0; i < ShardCount; i++ {
		shard := &db.shards[i]
		shard.lock.Lock()
		shard.data = nil
		shard.lock.Unlock()
	}
	atomic.StoreInt64(&db.usedMemory, 0)
	db.ResetVersionState()

	return nil
}

// Close 关闭数据库
func (db *Database) Close() error {
	db.disableExpireCleaner()
	db.operationMu.Lock()
	defer db.operationMu.Unlock()
	return db.closeLocked()
}

func (db *Database) disableExpireCleaner() {
	db.expireMu.Lock()
	defer db.expireMu.Unlock()
	db.expireClosed = true
	db.stopExpireCleanerLocked()
}

func (db *Database) closeLocked() error {
	if db.closed {
		return nil
	}
	db.closed = true
	db.notifyChange()

	if db.hasPersistence() {
		return db.persistenceClose()
	}
	return nil
}

func (db *Database) ID() int { return db.id }

// GetStats 获取数据库统计信息
func (db *Database) GetStats() map[string]interface{} {
	db.operationMu.RLock()
	defer db.operationMu.RUnlock()
	stats := make(map[string]interface{})

	stats["db_id"] = db.id
	stats["storage_backend"] = config.StorageGoLog
	keyCount := 0
	for i := 0; i < ShardCount; i++ {
		shard := &db.shards[i]
		shard.lock.RLock()
		keyCount += len(shard.data)
		shard.lock.RUnlock()
	}
	stats["memory_keys"] = keyCount
	stats["used_memory_bytes"] = atomic.LoadInt64(&db.usedMemory)
	stats["pending_memory_bytes"] = db.pendingMemory.Load()
	stats["max_memory_bytes"] = db.maxMemory
	stats["max_memory_policy"] = db.evictionPolicy
	stats["expire_runs"] = db.expireRuns.Load()
	stats["expire_scanned"] = db.expireScanned.Load()
	stats["expire_expired"] = db.expireExpired.Load()
	stats["expire_duration_ms"] = float64(db.expireDurationNanos.Load()) / 1e6
	stats["persistence_write_mode"] = "strong"
	stats["persistence_durability"] = db.persistenceDurability()
	if v := db.persistenceLastError.Load(); v != nil {
		stats["persistence_last_error"] = v.(string)
	} else {
		stats["persistence_last_error"] = ""
	}

	if db.hasPersistence() {
		stats["mode"] = "GoLog"
		stats["persistence_enabled"] = true
		stats["persistence"] = db.persistenceStats()
	} else {
		stats["mode"] = "Memory"
		stats["persistence_enabled"] = false
	}

	return stats
}

func (db *Database) Get(key string) (result0 *datastruct.DataValue, result1 bool) {
	stripe := db.beginKeyRead(key)
	defer db.endKeyOperation(stripe, false)
	if db.closed {
		return
	}
	result0, result1 = db.getLiveValue(key)
	if result1 {
		result0 = db.cloneValue(result0)
		result1 = result0 != nil
	}
	return
}

func (db *Database) GetBytes(key []byte) (*datastruct.DataValue, bool) {
	return db.Get(bytesToString(key))
}

func (db *Database) Set(key string, value *datastruct.DataValue) (err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	if value == nil || value.Value == nil {
		return fmt.Errorf("value is required")
	}
	value = db.cloneValue(value)
	if value == nil {
		return fmt.Errorf("unable to copy value")
	}
	return db.storeOwnedValue(key, value)
}

func (db *Database) SetBytes(key []byte, value *datastruct.DataValue) error {
	return db.Set(bytesToString(key), value)
}

func (db *Database) DeleteWithError(key string) (result0 bool, err error) {
	if err = db.lockMutation(); err != nil {
		return
	}
	defer db.unlockMutation(&err)
	return db.deleteWithErrorLocked(key)
}

func (db *Database) Delete(key string) bool {
	deleted, err := db.DeleteWithError(key)
	return err == nil && deleted
}

func (db *Database) DeleteBytes(key []byte) bool {
	return db.Delete(bytesToString(key))
}

func (db *Database) Exists(key string) (result0 bool) {
	if db.lockOpen() != nil {
		return
	}
	defer db.operationMu.Unlock()
	return db.existsLocked(key)
}

func (db *Database) Keys() (result0 []string) {
	if db.lockOpen() != nil {
		return
	}
	defer db.operationMu.Unlock()
	return db.keysLocked()
}
