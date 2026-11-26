package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestConfigRejectsInvalidPersistenceAndLimits(t *testing.T) {
	for _, modify := range []func(*Config){
		func(c *Config) { c.DBCount = 0 },
		func(c *Config) { c.NetworkType = "gnte" },
		func(c *Config) { c.PersistenceDurability = "sycn" },
		func(c *Config) { c.PersistenceWriteMode = "strnog" },
		func(c *Config) { c.ColdStartStrategy = "lasy_load" },
		func(c *Config) { c.EngineSegmentSize = 1024 },
		func(c *Config) { c.MaxMemory = -1 },
		func(c *Config) { c.GoLogGroupMax = 33 },
	} {
		cfg := defaultConfigNoEnv()
		modify(cfg)
		if err := cfg.Validate(); err == nil {
			t.Fatal("expected invalid configuration to fail")
		}
	}
}

func TestGoLogGroupConfiguration(t *testing.T) {
	t.Setenv("KERNIVA_GO_LOG_GROUP_MAX", "8")
	cfg := DefaultConfig()
	cfg.StorageBackend = StorageGoLog
	cfg.ColdStartStrategy = "load_all"
	cfg.MaxMemoryPolicy = "noeviction"
	if cfg.GoLogGroupMax != 8 {
		t.Fatalf("environment group size = %d, want 8", cfg.GoLogGroupMax)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.PersistenceDurability = "none"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected group sync to reject none durability")
	}
	cfg.PersistenceDurability = "sync"
	for _, n := range []int{0, 1, 8, 16, 17, 32} {
		cfg.GoLogGroupMax = n
		if err := cfg.Validate(); err != nil {
			t.Fatalf("rejected synchronous group size %d: %v", n, err)
		}
	}
	cfg.GoLogGroupMax = 33
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected oversized group to fail validation")
	}
}

func TestConfigRejectsMalformedEnvironment(t *testing.T) {
	t.Setenv("KERNIVA_PORT", "not-a-number")
	if err := DefaultConfig().Validate(); err == nil {
		t.Fatal("expected malformed port to fail")
	}
}

func TestConfigRejectsUnknownYAMLField(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("persistence_durabilty: sync\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFromFile(path); err == nil {
		t.Fatal("expected unknown field to fail")
	}
}

func TestGoPersistenceSwitches(t *testing.T) {
	enabled, disabled := true, false
	for _, tc := range []struct {
		name                                   string
		log, snapshot                          *bool
		master                                 bool
		wantLog, wantSnapshot, wantMaintenance bool
	}{
		{name: "default", master: true, wantLog: true, wantMaintenance: true},
		{name: "enable only incremental log setting", log: &enabled, master: true, wantLog: true},
		{name: "disable only incremental log setting", log: &disabled, master: true},
		{name: "disable only snapshot setting", snapshot: &disabled, master: true, wantLog: true},
		{name: "default log with snapshots", snapshot: &enabled, master: true, wantLog: true, wantSnapshot: true, wantMaintenance: true},
		{name: "both", log: &enabled, snapshot: &enabled, master: true, wantLog: true, wantSnapshot: true, wantMaintenance: true},
		{name: "log only", log: &enabled, snapshot: &disabled, master: true, wantLog: true},
		{name: "snapshot only", log: &disabled, snapshot: &enabled, master: true, wantSnapshot: true},
		{name: "memory", log: &disabled, snapshot: &disabled, master: true},
		{name: "master switch", log: &enabled, snapshot: &enabled, master: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := defaultConfigNoEnv()
			cfg.StorageBackend = StorageGoLog
			cfg.PersistenceEnabled = tc.master
			cfg.ColdStartStrategy = "load_all"
			cfg.GoLogEnabled, cfg.SnapshotEnabled = tc.log, tc.snapshot
			if !tc.wantLog && !tc.wantSnapshot {
				cfg.DataDir = ""
			}
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
			if got := cfg.UsesGoLog(); got != tc.wantLog {
				t.Fatalf("incremental log enabled = %t, want %t", got, tc.wantLog)
			}
			if got := cfg.UsesGoSnapshot(); got != tc.wantSnapshot {
				t.Fatalf("snapshot enabled = %t, want %t", got, tc.wantSnapshot)
			}
			if got := cfg.AllowsGoLogMaintenance(); got != tc.wantMaintenance {
				t.Fatalf("incremental log maintenance enabled = %t, want %t", got, tc.wantMaintenance)
			}
		})
	}
}

func TestGoPersistenceYAMLAndEnvironment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("storage_backend: go-log\ncold_start_strategy: load_all\ngo_log_enabled: false\nsnapshot_enabled: true\nsnapshot_interval_seconds: 60\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadFromFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.UsesGoLog() || !cfg.UsesGoSnapshot() || cfg.SnapshotInterval() != time.Minute {
		t.Fatal("expected snapshot-only YAML configuration with a one-minute interval")
	}
	t.Setenv("KERNIVA_GO_LOG_ENABLED", "true")
	t.Setenv("KERNIVA_SNAPSHOT_ENABLED", "false")
	t.Setenv("KERNIVA_SNAPSHOT_INTERVAL_SECONDS", "120")
	cfg, err = LoadFromFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.UsesGoLog() || cfg.UsesGoSnapshot() || cfg.SnapshotInterval() != 2*time.Minute {
		t.Fatal("expected log-only environment overrides and a two-minute interval")
	}
	t.Setenv("KERNIVA_SNAPSHOT_INTERVAL_SECONDS", "-1")
	if _, err := LoadFromFile(path); err == nil {
		t.Fatal("expected negative snapshot interval to fail validation")
	}
}

func TestExplicitLogRequiresGoLogBackend(t *testing.T) {
	cfg := defaultConfigNoEnv()
	enabled := true
	cfg.StorageBackend = "legacy"
	cfg.GoLogEnabled = &enabled
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected explicit Go log on legacy backend to fail")
	}
}

func TestShippedConfigurationsMatchDefaults(t *testing.T) {
	want := DefaultConfig()
	if want.StorageBackend != StorageGoLog || want.ColdStartStrategy != "load_all" || !want.UsesGoLog() {
		t.Fatalf("unexpected default storage configuration: %+v", want)
	}
	for _, path := range []string{"../config.yaml", "../config.golog.yaml"} {
		got, err := LoadFromFile(path)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s differs from built-in configuration: %+v, %v", path, got, err)
		}
	}
}

func TestFileInheritsStorageDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("port: 12345\nsnapshot_enabled: true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadFromFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Port != 12345 || !cfg.UsesGoLog() || !cfg.UsesGoSnapshot() || cfg.ColdStartStrategy != "load_all" {
		t.Fatalf("unexpected inherited configuration: %+v", cfg)
	}
}

func TestRetiredStorageConfigurations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	for _, backend := range []string{"legacy", "rust-memory", "rust-memory-sync"} {
		t.Run(backend, func(t *testing.T) {
			t.Setenv("KERNIVA_STORAGE_BACKEND", backend)
			if err := DefaultConfig().Validate(); err == nil || !strings.Contains(err.Error(), backend) {
				t.Fatalf("retired environment selector returned %v", err)
			}
			t.Setenv("KERNIVA_STORAGE_BACKEND", StorageGoLog)
			if err := os.WriteFile(path, []byte("storage_backend: "+backend+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadFromFile(path); err == nil || !strings.Contains(err.Error(), backend) {
				t.Fatalf("retired file selector returned %v", err)
			}
		})
	}
	for _, field := range []string{"persistence_type", "engine_checkpoint_after_ops", "rust_memory_group_max", "rust_memory_shards", "rust_memory_read_during_sync", "aof_enabled", "aof_path", "rdb_path"} {
		t.Run(field, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(field+": 1\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadFromFile(path); err == nil || !strings.Contains(err.Error(), field) {
				t.Fatalf("retired YAML field returned %v", err)
			}
			name := "KERNIVA_" + strings.ToUpper(field)
			t.Setenv(name, "1")
			if err := DefaultConfig().Validate(); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("retired environment variable returned %v", err)
			}
		})
	}
}

func TestImplicitGroupFollowsDurability(t *testing.T) {
	for _, tc := range []struct {
		name, file, durabilityEnv, groupEnv string
		want                                int
		reject                              bool
	}{
		{name: "file none", file: "persistence_durability: none", want: 0},
		{name: "env none", file: "port: 16379", durabilityEnv: "none", want: 0},
		{name: "environment selects sync", file: "persistence_durability: none", durabilityEnv: "sync", want: 8},
		{name: "explicit zero", file: "go_log_group_max: 0", want: 0},
		{name: "explicit one", file: "go_log_group_max: 1", durabilityEnv: "none", want: 1},
		{name: "explicit file conflict", file: "go_log_group_max: 8", durabilityEnv: "none", reject: true},
		{name: "explicit env conflict", file: "persistence_durability: none", groupEnv: "8", reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.file+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("KERNIVA_PERSISTENCE_DURABILITY", tc.durabilityEnv)
			t.Setenv("KERNIVA_GO_LOG_GROUP_MAX", tc.groupEnv)
			cfg, err := LoadFromFile(path)
			if tc.reject {
				if err == nil || !strings.Contains(err.Error(), "go_log_group_max") {
					t.Fatalf("expected group conflict, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.GoLogGroupMax != tc.want {
				t.Fatalf("group limit = %d, want %d", cfg.GoLogGroupMax, tc.want)
			}
		})
	}
	t.Setenv("KERNIVA_PERSISTENCE_DURABILITY", "none")
	t.Setenv("KERNIVA_GO_LOG_GROUP_MAX", "")
	for _, cfgPath := range []string{"../config.yaml", "../config.golog.yaml"} {
		cfg, err := LoadFromFile(cfgPath)
		if err != nil || cfg.GoLogGroupMax != 0 {
			t.Fatalf("environment override for %s: %+v, %v", cfgPath, cfg, err)
		}
	}
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil || cfg.GoLogGroupMax != 0 {
		t.Fatalf("built-in environment override: %+v, %v", cfg, err)
	}
}
