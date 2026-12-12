package database

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/gologstate"
)

// Existing Rust or LSM data must trigger a migration error unless a usable
// Go history already exists. Detection must leave the old bytes intact (622e16d).
func TestPropertyRetiredStorageDoesNotOpenAsEmpty(t *testing.T) {
	artifacts := []string{"meta/checkpoint.bin", "memory-v1.wal", "segments/0001.seg", "sstable/0001", "vlog/0001", "wal/0001"}
	for artifactIndex, artifact := range artifacts {
		for _, history := range []string{"none", "WAL", "snapshot"} {
			t.Run(fmt.Sprintf("%s/%s", artifact, history), func(t *testing.T) {
				cfg := goPersistenceTestConfig(t, history != "snapshot", history == "snapshot")
				if history != "none" {
					manager := openGoPersistenceTestManager(t, cfg)
					if err := manager.GetDefaultDB().SetStringBytes([]byte("witness"), []byte(history)); err != nil {
						t.Fatal(err)
					}
					closeGoPersistenceTestManager(t, manager)
				}
				legacyRoot := cfg.DataDir
				if artifactIndex%2 != 0 {
					legacyRoot = filepath.Join(legacyRoot, "rust-memory-v1")
				}
				dbName := fmt.Sprintf("db_%d", artifactIndex*3)
				path := filepath.Join(legacyRoot, dbName, filepath.FromSlash(artifact))
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				data := []byte{0, 255, byte(artifactIndex), 128}
				if err := os.WriteFile(path, data, 0o600); err != nil {
					t.Fatal(err)
				}
				if history == "none" {
					manager, err := NewDBManagerChecked(cfg)
					if err == nil {
						_ = manager.Close()
						t.Fatal("started Go persistence over an unconverted directory")
					}
					if !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "previous Kerniva version") {
						t.Fatalf("startup error omits the legacy path or migration advice: %v", err)
					}
					if _, err := os.Stat(filepath.Join(cfg.DataDir, gologstate.WALDir)); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("failed startup created Go WAL storage: %v", err)
					}
				} else {
					manager := openGoPersistenceTestManager(t, cfg)
					requireString(t, manager.GetDefaultDB(), "witness", history)
					closeGoPersistenceTestManager(t, manager)
				}
				preserved, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(preserved, data) {
					t.Fatalf("startup changed legacy artifact %s to %v (%v)", path, preserved, err)
				}
			})
		}
	}
}
