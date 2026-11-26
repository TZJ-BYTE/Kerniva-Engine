package database

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/config"
)

func TestGoPersistenceRetiredStorage(t *testing.T) {
	for _, file := range []string{
		"db_0/segments/0000000001.seg",
		"db_17/meta/checkpoint.bin",
		"db_0/wal/current.wal",
		"rust-memory-v1/db_0/memory-v1.wal",
	} {
		t.Run(file, func(t *testing.T) {
			cfg := config.DefaultConfig()
			cfg.DataDir = t.TempDir()
			cfg.DBCount = 1
			legacy := filepath.Join(cfg.DataDir, filepath.FromSlash(file))
			if err := os.MkdirAll(filepath.Dir(legacy), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(legacy, []byte("old data"), 0o600); err != nil {
				t.Fatal(err)
			}
			manager, err := NewDBManagerChecked(cfg)
			if err == nil {
				_ = manager.Close()
				t.Fatal("Go persistence opened retired storage as an empty database")
			}
			if !strings.Contains(err.Error(), legacy) || !strings.Contains(err.Error(), "previous Kerniva version") {
				t.Fatalf("unexpected startup error: %v", err)
			}
			if _, err := os.Stat(filepath.Join(cfg.DataDir, "go-log-v1")); !os.IsNotExist(err) {
				t.Fatalf("Go WAL directory exists after rejecting retired storage: %v", err)
			}
		})
	}
}

func TestGoPersistencePrefersExistingWALOverRetiredStorage(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.DataDir = t.TempDir()
	cfg.DBCount = 1
	manager, err := NewDBManagerChecked(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.GetDefaultDB().SetStringBytes([]byte("key"), []byte("Go WAL")); err != nil {
		t.Fatal(err)
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	// Legacy Go WAL roots originally did not have a mode marker.
	if err := os.Remove(filepath.Join(cfg.DataDir, goPersistenceModeFile)); err != nil {
		t.Fatal(err)
	}
	legacyDir := filepath.Join(cfg.DataDir, "db_0", "segments")
	if err := os.MkdirAll(legacyDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, "0000000001.seg"), []byte("old data"), 0o600); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewDBManagerChecked(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	requireString(t, reopened.GetDefaultDB(), "key", "Go WAL")
}
