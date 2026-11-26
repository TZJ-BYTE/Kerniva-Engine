package config

import (
	"bytes"
	"fmt"
	"os"

	"go.yaml.in/yaml/v3"
)

func defaultConfigNoEnv() *Config {
	return &Config{
		Host:            "127.0.0.1",
		Port:            16379,
		NetworkType:     "gnet",
		RespMaxBulkLen:  64 << 20,
		RespMaxArrayLen: 1 << 20,
		DBCount:         16,
		StorageBackend:  StorageGoLog,
		MaxMemory:       256 * 1024 * 1024,
		MaxMemoryPolicy: "noeviction",

		PersistenceEnabled:     true,
		DataDir:                "./data",
		ColdStartStrategy:      "load_all",
		PersistenceWriteMode:   "strong",
		PersistenceDurability:  "sync",
		EngineSegmentSize:      4 << 20,
		GoLogSegmentAgeSeconds: 30,
		GoLogGroupMax:          8,

		LogLevel:      "info",
		LogPath:       "./logs/kerniva.log",
		LogMaxSizeMB:  100,
		LogMaxBackups: 3,
		LogMaxAgeDays: 7,

		PprofEnabled: false,
		PprofAddr:    "127.0.0.1:6060",
	}
}

func LoadFromFile(path string) (*Config, error) {
	cfg := defaultConfigNoEnv()
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	// Set the implicit group limit before loading explicit file and environment
	// values, so an explicit incompatible group still fails validation.
	var durability struct {
		Value string `yaml:"persistence_durability"`
	}
	if err := yaml.Unmarshal(b, &durability); err != nil {
		return nil, fmt.Errorf("parse config file: %w", err)
	}
	cfg.setDefaultGroupLimit(durability.Value)
	decoder := yaml.NewDecoder(bytes.NewReader(b))
	decoder.KnownFields(true)
	if err := decoder.Decode(cfg); err != nil {
		return nil, fmt.Errorf("parse config file: %w", err)
	}
	if cfg.StorageBackend != StorageGoLog {
		return nil, fmt.Errorf("unsupported storage_backend %q in %s; supported backend is go-log", cfg.StorageBackend, path)
	}
	cfg.applyEnvOverrides()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	return cfg, nil
}
