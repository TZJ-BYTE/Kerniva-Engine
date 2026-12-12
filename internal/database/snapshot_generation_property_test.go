package database

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// A selected generation must still be the latest under the snapshot lock.
// Startup must fail before restoring data if selection is stale (9f268c9).
func TestPropertySnapshotPinsSelectedGeneration(t *testing.T) {
	source := NewDatabase(0)
	t.Cleanup(func() { source.Close() })
	root := filepath.Join(t.TempDir(), "snapshots")
	const generations = 4
	for current := uint64(0); current <= generations; current++ {
		if current != 0 {
			if err := source.SetStringBytes([]byte("snapshot"), []byte(fmt.Sprint(current))); err != nil {
				t.Fatal(err)
			}
			if err := SaveSnapshot(root, []*Database{source}); err != nil {
				t.Fatal(err)
			}
		}
		for selected := uint64(0); selected <= generations+1; selected++ {
			t.Run(fmt.Sprintf("latest=%d/selected=%d", current, selected), func(t *testing.T) {
				live := NewDatabase(0)
				t.Cleanup(func() { live.Close() })
				err := loadSnapshotGeneration(root, []*Database{live}, &selected)
				if selected != current {
					if err == nil || !strings.Contains(err.Error(), "snapshot generation") {
						t.Fatalf("expected selected-generation error, got %v", err)
					}
					if _, restored := live.Get("snapshot"); restored {
						t.Fatal("restored values before verifying the selected generation")
					}
				} else if err != nil {
					t.Fatal(err)
				} else if current != 0 {
					requireString(t, live, "snapshot", fmt.Sprint(current))
				}
			})
		}
	}
}
