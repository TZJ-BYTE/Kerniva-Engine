package database

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// Switching WAL and snapshots must preserve the latest state across
// databases, including deletions while the WAL is inactive (ddea143,
// b758427, 461e028). The offline maintainer must follow the primary's
// selected mode after each switch (ec5545f).
func TestPropertyPersistenceModeSwitches(t *testing.T) {
	const databaseCount, keyCount = 3, 6
	type mode struct{ wal, snapshot bool }
	modes := []mode{{true, false}, {false, true}, {true, true}}
	for _, seed := range []int64{3, 11, 61, 107} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			random := rand.New(rand.NewSource(seed))
			cfg := goPersistenceTestConfig(t, true, false)
			cfg.DBCount = databaseCount
			cfg.SnapshotIntervalSeconds = 0
			var model [databaseCount][keyCount]string
			phases := []mode{modes[0], modes[1], modes[0], modes[2]}
			for range 5 {
				phases = append(phases, modes[random.Intn(len(modes))])
			}
			phases = append(phases, modes[0])
			for phase, settings := range phases {
				cfg.GoLogEnabled = &settings.wal
				cfg.SnapshotEnabled = &settings.snapshot
				manager := openGoPersistenceTestManager(t, cfg)
				// The native Go-log maintainer consumes this byte under
				// its shared policy protocol. In explicit modes it may
				// publish snapshots only while both switches are on.
				policyPath := filepath.Join(cfg.DataDir, "go-log-v1", ".snapshot-maintenance")
				policy, err := os.ReadFile(policyPath)
				if err != nil {
					t.Fatal(err)
				}
				wantPolicy := "0"
				if settings.wal && settings.snapshot {
					wantPolicy = "1"
				}
				if string(policy) != wantPolicy {
					t.Fatalf("phase %d (%+v): maintainer policy = %q, want %q", phase, settings, policy, wantPolicy)
				}
				var dbs [databaseCount]*Database
				for dbIndex := range dbs {
					db, err := manager.GetDBByIndex(dbIndex)
					if err != nil {
						t.Fatal(err)
					}
					dbs[dbIndex] = db
					for keyIndex, want := range model[dbIndex] {
						key := fmt.Sprintf("key-%d", keyIndex)
						if want == "" {
							if _, exists := db.Get(key); exists {
								t.Fatalf("phase %d (%+v), DB %d: resurrected %s", phase, settings, dbIndex, key)
							}
						} else {
							requireString(t, db, key, want)
						}
					}
				}

				// Ensure the snapshot-only phase removes an existing WAL
				// key and writes a replacement in a different database.
				if phase == 1 {
					if !dbs[2].Delete("key-0") {
						t.Fatal("snapshot-only mode lost the key before deletion")
					}
					model[2][0] = ""
				}
				for operation := range 9 {
					dbIndex, keyIndex := random.Intn(databaseCount), random.Intn(keyCount)
					if operation == 8 {
						dbIndex, keyIndex = 2, 0
						if phase == 1 {
							dbIndex = 1
						}
					}
					key := fmt.Sprintf("key-%d", keyIndex)
					if operation != 8 && random.Intn(3) == 0 {
						if deleted := dbs[dbIndex].Delete(key); deleted != (model[dbIndex][keyIndex] != "") {
							t.Fatalf("phase %d, DB %d: unexpected deletion result for %s", phase, dbIndex, key)
						}
						model[dbIndex][keyIndex] = ""
						continue
					}
					if phase == 1 && dbIndex == 2 && keyIndex == 0 {
						continue
					}
					value := fmt.Sprintf("value-%d-%d-%d", seed, phase, operation)
					if err := dbs[dbIndex].SetStringBytes([]byte(key), []byte(value)); err != nil {
						t.Fatal(err)
					}
					model[dbIndex][keyIndex] = value
				}
				closeGoPersistenceTestManager(t, manager)
			}
		})
	}
}
