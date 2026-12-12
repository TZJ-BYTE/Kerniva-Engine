package database

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/TZJ-BYTE/Kerniva/config"
	"github.com/TZJ-BYTE/Kerniva/internal/golog"
	"github.com/TZJ-BYTE/Kerniva/pkg/logger"
)

// DBManager 数据库管理器
type DBManager struct {
	gate        executionGate
	scriptCache ScriptCache
	databases   []*Database
	config      *config.Config

	persistenceEnabled bool
	dataDir            string
	goPersistence      *goPersistenceMode
	snapshotStop       chan struct{}
	snapshotDone       chan struct{}
	closeOnce          sync.Once
	closeErr           error
}

// NewDBManager 创建数据库管理器
func NewDBManager(cfg *config.Config) *DBManager {
	manager, err := NewDBManagerChecked(cfg)
	if err != nil {
		panic(err)
	}
	return manager
}

func NewDBManagerChecked(cfg *config.Config) (*DBManager, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	goLogEnabled := cfg.UsesGoLog()
	snapshotEnabled := cfg.UsesGoSnapshot()
	manager := &DBManager{
		config:             cfg,
		databases:          make([]*Database, 0, cfg.DBCount),
		persistenceEnabled: goLogEnabled || snapshotEnabled,
	}
	manager.gate.order = nextExecutionGateID.Add(1)
	if goLogEnabled || snapshotEnabled {
		mode, err := openGoPersistenceMode(cfg.DataDir, goLogEnabled, snapshotEnabled, cfg.DBCount)
		if err != nil {
			return nil, err
		}
		manager.goPersistence = mode
		if err := setGoMaintenance(mode.logDir, goLogEnabled, cfg.AllowsGoLogMaintenance() && !mode.needsImport); err != nil {
			return nil, errors.Join(err, mode.close())
		}
		if goLogEnabled {
			manager.dataDir = mode.logDir
		} else {
			manager.dataDir = mode.snapshotDir
		}
	} else if cfg.DataDir != "" {
		logDir := filepath.Join(cfg.DataDir, "go-log-v1")
		if _, err := os.Stat(logDir); err == nil {
			mode, err := lockGoPersistenceRoot(cfg.DataDir, false)
			if err != nil {
				return nil, err
			}
			err = errors.Join(setGoMaintenance(mode.logDir, false, false), mode.close())
			if err != nil {
				return nil, err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}

	maxMemory := cfg.MaxMemory
	if maxMemory == 0 {
		maxMemory = math.MaxInt64
	}
	for i := 0; i < cfg.DBCount; i++ {
		dbConfig := &DatabaseConfig{
			MaxMemory:       maxMemory,
			MaxMemoryPolicy: cfg.MaxMemoryPolicy,
		}
		if goLogEnabled {
			dbConfig.Type = Persistent
			dbConfig.DataDir = filepath.Join(manager.dataDir, fmt.Sprintf("db_%d", i))
			if cfg.EngineSegmentSize > 0 {
				dbConfig.GoLogSegmentBytes = uint64(cfg.EngineSegmentSize)
			}
			dbConfig.GoLogSegmentAge = time.Duration(cfg.GoLogSegmentAgeSeconds) * time.Second
			dbConfig.GoLogGroupMax = cfg.GoLogGroupMax
			dbConfig.Durability = cfg.PersistenceDurability
		}
		if manager.goPersistence != nil && manager.goPersistence.needsImport {
			manager.databases = append(manager.databases, newResidentDatabase(i, dbConfig))
			continue
		}
		db, err := NewDatabaseWithConfig(i, dbConfig)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("initialize database %d: %w", i, err), manager.closeDatabases())
		}
		manager.databases = append(manager.databases, db)
	}

	for _, db := range manager.databases {
		db.manager = manager
	}

	if snapshotEnabled && !goLogEnabled {
		mode := manager.goPersistence
		if mode.walExportDBCount != 0 {
			if err := mode.exportWAL(manager.databases); err != nil {
				return nil, errors.Join(err, manager.closeDatabases())
			}
		} else if err := loadSnapshotGeneration(mode.snapshotDir, manager.databases, &mode.generation); err != nil {
			return nil, errors.Join(fmt.Errorf("restore Go snapshot: %w", err), manager.closeDatabases())
		}
	}
	if manager.goPersistence != nil {
		mode := manager.goPersistence
		if mode.needsImport {
			if err := mode.importSnapshot(manager.databases); err != nil {
				return nil, errors.Join(err, manager.closeDatabases())
			}
			if cfg.AllowsGoLogMaintenance() {
				if err := setGoMaintenance(mode.logDir, true, true); err != nil {
					return nil, errors.Join(err, manager.closeDatabases())
				}
			}
		} else if mode.walExportDBCount == 0 {
			if err := mode.startWriting(); err != nil {
				return nil, errors.Join(err, manager.closeDatabases())
			}
		}
	}
	for _, db := range manager.databases {
		db.StartExpireCleaner()
	}
	if snapshotEnabled {
		manager.startSnapshots(cfg.SnapshotInterval())
	}
	if manager.persistenceEnabled {
		logger.Info("初始化 %d 个持久化数据库，数据目录：%s", cfg.DBCount, manager.dataDir)
	} else {
		logger.Info("初始化 %d 个数据库（纯内存模式）", cfg.DBCount)
	}
	return manager, nil
}

func setGoMaintenance(logDir string, useWAL, allowed bool) error {
	if !useWAL {
		if _, err := os.Stat(logDir); errors.Is(err, os.ErrNotExist) {
			return nil
		} else if err != nil {
			return err
		}
	}
	if err := golog.SetMaintenanceAllowed(logDir, allowed); err != nil {
		return fmt.Errorf("configure Go WAL maintenance: %w", err)
	}
	return nil
}

func (m *DBManager) startSnapshots(interval time.Duration) {
	m.snapshotStop = make(chan struct{})
	m.snapshotDone = make(chan struct{})
	go func() {
		defer close(m.snapshotDone)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-m.snapshotStop:
				return
			case <-ticker.C:
				if err := m.savePeriodicSnapshot(); err != nil {
					logger.Error("保存 Go 快照失败：%v", err)
				}
			}
		}
	}()
}

func (m *DBManager) savePeriodicSnapshot() error {
	if err := SaveSnapshot(m.goPersistence.snapshotDir, m.databases); err != nil {
		return err
	}
	return m.goPersistence.recordSnapshotGeneration()
}

// GetDefaultDB 获取默认数据库 (DB 0)
func (m *DBManager) GetDefaultDB() *Database {
	return m.databases[0]
}

// GetDBByIndex 根据索引获取数据库
func (m *DBManager) GetDBByIndex(index int) (*Database, error) {
	if index < 0 || index >= len(m.databases) {
		return nil, fmt.Errorf("DB index out of range")
	}
	return m.databases[index], nil
}

// Manager returns the database's owning manager, if any.
func (db *Database) Manager() *DBManager {
	if db == nil {
		return nil
	}
	return db.manager
}

// FlushAll 清空所有数据库
func (m *DBManager) FlushAll() error {
	for _, db := range m.databases {
		if err := db.Clear(); err != nil {
			return err
		}
	}
	logger.Info("清空所有数据库")
	return nil
}

// DBCount 返回数据库数量
func (m *DBManager) DBCount() int {
	return len(m.databases)
}

// Close 关闭所有数据库
func (m *DBManager) Close() error {
	m.closeOnce.Do(func() {
		if m.snapshotStop != nil {
			close(m.snapshotStop)
			<-m.snapshotDone
			for _, db := range m.databases {
				db.disableExpireCleaner()
			}
			if err := saveSnapshot(m.goPersistence.snapshotDir, m.databases, true); err != nil {
				m.closeErr = errors.Join(fmt.Errorf("save final Go snapshot: %w", err), m.closeDatabaseHandles())
			}
		} else {
			m.closeErr = m.closeDatabaseHandles()
		}
		if m.goPersistence != nil {
			if m.closeErr == nil && m.snapshotStop != nil {
				m.closeErr = m.goPersistence.finalSnapshotSaved()
			}
			m.closeErr = errors.Join(m.closeErr, m.goPersistence.close())
		}
	})
	return m.closeErr
}

func (m *DBManager) closeDatabases() error {
	err := m.closeDatabaseHandles()
	if m.goPersistence != nil {
		err = errors.Join(err, m.goPersistence.close())
	}
	return err
}

func (m *DBManager) closeDatabaseHandles() error {
	var result error
	for _, db := range m.databases {
		if err := db.Close(); err != nil {
			result = errors.Join(result, fmt.Errorf("close database %d: %w", db.id, err))
		}
	}
	return result
}

// GetStats 获取统计信息
func (m *DBManager) GetStats() map[string]interface{} {
	stats := make(map[string]interface{})

	stats["db_count"] = m.DBCount()
	stats["persistence_enabled"] = m.persistenceEnabled

	if m.persistenceEnabled {
		stats["data_dir"] = m.dataDir
	}
	stats["storage_backend"] = config.StorageGoLog
	stats["go_log_enabled"] = m.config.UsesGoLog()
	stats["snapshot_enabled"] = m.config.UsesGoSnapshot()
	stats["log_maintenance_allowed"] = m.config.AllowsGoLogMaintenance()
	if m.config.UsesGoSnapshot() {
		stats["snapshot_interval_seconds"] = int64(m.config.SnapshotInterval() / time.Second)
	}

	// 收集所有数据库的统计信息
	dbStats := make([]map[string]interface{}, len(m.databases))
	for i, db := range m.databases {
		dbStats[i] = db.GetStats()
	}
	stats["databases"] = dbStats

	return stats
}
