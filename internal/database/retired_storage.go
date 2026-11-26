package database

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func (m *goPersistenceMode) checkRetiredStorage() error {
	for _, root := range []string{m.root, filepath.Join(m.root, "rust-memory-v1")} {
		entries, err := os.ReadDir(root)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		for _, entry := range entries {
			name := entry.Name()
			suffix, ok := strings.CutPrefix(name, "db_")
			id, err := strconv.Atoi(suffix)
			if !ok || id < 0 || err != nil || strconv.Itoa(id) != suffix {
				continue
			}
			dir := filepath.Join(root, name)
			if !entry.IsDir() && entry.Type()&os.ModeSymlink == 0 {
				continue
			}
			legacy, err := retiredDatabaseFile(dir)
			if err != nil {
				return err
			}
			if legacy == "" {
				continue
			}
			generation, err := m.latestSnapshot()
			if err != nil || generation != 0 {
				return err
			}
			if checkWALDatabase(filepath.Join(m.logDir, "db_0")) == nil {
				return nil
			}
			return fmt.Errorf("retired storage data found at %s; use a separate data_dir or export the data with a previous Kerniva version", legacy)
		}
	}
	return nil
}

func retiredDatabaseFile(dir string) (string, error) {
	for _, name := range []string{"meta/checkpoint.bin", "memory-v1.wal"} {
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err == nil && !info.IsDir() {
			return path, nil
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
	for _, name := range []string{"segments", "sstable", "vlog", "wal"} {
		path := filepath.Join(dir, name)
		files, err := os.ReadDir(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		for _, file := range files {
			if file.IsDir() || name == "segments" && !strings.HasSuffix(file.Name(), ".seg") {
				continue
			}
			info, err := file.Info()
			if err != nil {
				return "", err
			}
			if info.Size() > 0 {
				return filepath.Join(path, file.Name()), nil
			}
		}
	}
	return "", nil
}
