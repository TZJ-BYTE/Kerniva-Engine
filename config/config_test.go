package config

import (
	"bytes"
	"cmp"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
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
	path := filepath.Join(t.TempDir(), "config.yaml")
	type switches struct{ log, snapshot string }
	var modes []switches
	states := []string{"", "false", "true"}
	for _, log := range states {
		for _, snapshot := range states {
			modes = append(modes, switches{log, snapshot})
		}
	}
	setOptional := func(name, value string) {
		t.Helper()
		t.Setenv(name, value)
		if value == "" {
			if err := os.Unsetenv(name); err != nil {
				t.Fatal(err)
			}
		}
	}

	for _, master := range []bool{false, true} {
		t.Setenv("KERNIVA_PERSISTENCE_ENABLED", strconv.FormatBool(master))
		for _, file := range modes {
			settings := map[string]bool{}
			if file.log != "" {
				settings["go_log_enabled"] = file.log == "true"
			}
			if file.snapshot != "" {
				settings["snapshot_enabled"] = file.snapshot == "true"
			}
			raw, err := json.Marshal(settings)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			for _, env := range modes {
				setOptional("KERNIVA_GO_LOG_ENABLED", env.log)
				setOptional("KERNIVA_SNAPSHOT_ENABLED", env.snapshot)
				cfg, err := LoadFromFile(path)
				if err != nil {
					t.Fatal(err)
				}
				log, snapshot := cmp.Or(env.log, file.log), cmp.Or(env.snapshot, file.snapshot)
				wantLog, wantSnapshot := master && log != "false", master && snapshot == "true"
				legacy := log == "" && snapshot == ""
				wantMaintenance := wantLog && (legacy || wantSnapshot)
				cfg.DataDir = ""
				if valid := cfg.Validate() == nil; valid != (!wantLog && !wantSnapshot) {
					t.Fatalf("master=%t file=%+v env=%+v: empty data_dir accepted=%t", master, file, env, valid)
				}
				if cfg.UsesGoLog() != wantLog || cfg.UsesGoSnapshot() != wantSnapshot ||
					cfg.AllowsGoLogMaintenance() != wantMaintenance {
					t.Fatalf("master=%t file=%+v env=%+v: got log=%t snapshot=%t maintenance=%t; want %t %t %t",
						master, file, env, cfg.UsesGoLog(), cfg.UsesGoSnapshot(), cfg.AllowsGoLogMaintenance(),
						wantLog, wantSnapshot, wantMaintenance)
				}
			}
		}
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
	const canonical = "../config.yaml"
	got, err := LoadFromFile(canonical)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%s differs from built-in configuration: %+v, %v", canonical, got, err)
	}
	read := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
	}
	if !bytes.Equal(read(canonical), read("../config.golog.yaml")) {
		t.Fatal("refresh config.golog.yaml from config.yaml")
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
