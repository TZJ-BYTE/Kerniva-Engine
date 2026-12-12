package gologreplica

import (
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/gologstate"
)

// Every source entry point must reject unavailable WAL history, and existing
// HTTP handlers must recheck authority on each pull (e36cf19, fbe080e, 0578708).
func TestPropertyReplicationSourceTracksWALAuthority(t *testing.T) {
	type marker struct {
		text   string
		serves bool
	}
	for seed := int64(0); seed < 4; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			random := rand.New(rand.NewSource(seed))
			data := t.TempDir()
			root := filepath.Join(data, gologstate.WALDir)
			for _, missing := range []string{"", root, filepath.Join(data, fmt.Sprintf("missing-%d", random.Intn(1000)), gologstate.WALDir)} {
				requireUnavailableSource(t, missing)
				if missing != "" {
					if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("opening missing root %q changed it: %v", missing, err)
					}
				}
			}
			check(t, os.MkdirAll(filepath.Join(root, dbName(0)), 0700))
			modePath := filepath.Join(data, gologstate.ModeFile)
			identityPath := filepath.Join(root, sourceIDFile)
			for _, phase := range []string{"snapshot", "snapshot-import"} {
				check(t, os.WriteFile(modePath, []byte(fmt.Sprintf("%s %d\n", phase, 1+random.Intn(20))), 0600))
				requireUnavailableSource(t, root)
				if _, err := os.Stat(identityPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("refused source published an identity: %v", err)
				}
			}
			check(t, os.Remove(modePath))
			handler, err := NewSource(root)
			check(t, err)
			identity, err := os.ReadFile(identityPath)
			check(t, err)
			generation := 1 + random.Intn(1000)
			count := 1 + random.Intn(16)
			markers := []marker{
				{"", true},
				{"wal 0\n", true},
				{fmt.Sprintf("wal 0 %d\n", count), true},
				{fmt.Sprintf("handoff %d %d\n", generation, count), true},
				{fmt.Sprintf("snapshot %d 0\n", generation), false},
				{fmt.Sprintf("snapshot-import %d\n", generation), false},
				{fmt.Sprintf("wal %d %d\n", generation, count), false},
				{fmt.Sprintf("wal 0 -%d\n", count), false},
				{fmt.Sprintf("unknown %d\n", generation), false},
			}
			for _, index := range random.Perm(len(markers)) {
				current := markers[index]
				if current.text == "" {
					if err := os.Remove(modePath); err != nil && !errors.Is(err, os.ErrNotExist) {
						t.Fatal(err)
					}
				} else {
					check(t, os.WriteFile(modePath, []byte(current.text), 0600))
				}
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/pull?db=0&after=0", nil))
				if current.serves {
					if response.Code != http.StatusOK {
						t.Fatalf("marker %q: pull status %d, want 200", current.text, response.Code)
					}
					manifest, err := readManifest(response.Body)
					check(t, err)
					if manifest.Source != string(identity) {
						t.Fatalf("marker %q: pull changed identity from %q to %q", current.text, identity, manifest.Source)
					}
				} else {
					if response.Code != http.StatusServiceUnavailable {
						t.Fatalf("marker %q: pull status %d, want 503", current.text, response.Code)
					}
					requireUnavailableSource(t, root)
				}
			}
			finalIdentity, err := os.ReadFile(identityPath)
			check(t, err)
			if string(finalIdentity) != string(identity) {
				t.Fatalf("authority checks changed the source identity from %q to %q", identity, finalIdentity)
			}
		})
	}
}

func requireUnavailableSource(t *testing.T, root string) {
	t.Helper()
	if _, err := NewSource(root); err == nil {
		t.Fatalf("NewSource accepted %q", root)
	}
	_, lease, err := OpenLeasedSource(root)
	if lease != nil {
		defer lease.Close()
	}
	if err == nil {
		t.Fatalf("OpenLeasedSource accepted %q", root)
	}
	if _, err := RotateSourceID(root); err == nil {
		t.Fatalf("RotateSourceID accepted %q", root)
	}
}
