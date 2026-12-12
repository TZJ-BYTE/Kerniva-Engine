package command_test

import (
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

// SCAN over a static keyspace must enumerate the same filtered set across
// arbitrary page sizes and insertion orders (9aadbea).
func TestPropertyStaticScanPagination(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		t.Run(fmt.Sprintf("persistent=%t", persistent), func(t *testing.T) {
			for _, seed := range []int64{0, 1, 9, 42} {
				t.Run(fmt.Sprint(seed), func(t *testing.T) {
					random := rand.New(rand.NewSource(seed))
					cfg := database.DefaultDatabaseConfig()
					if persistent {
						cfg.Type = database.Persistent
						cfg.DataDir = t.TempDir()
						cfg.MaxMemoryPolicy = "noeviction"
					}
					db, err := database.NewDatabaseWithConfig(0, cfg)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { db.Close() })

					size := 45 + random.Intn(55)
					want := make(map[string][]string)
					for _, index := range random.Perm(size) {
						group := []string{"match", "other"}[random.Intn(2)]
						key := fmt.Sprintf("%s:%04d", group, index)
						if err := db.SetStringBytes([]byte(key), []byte("value")); err != nil {
							t.Fatal(err)
						}
						want[group+":*"] = append(want[group+":*"], key)
						want["*"] = append(want["*"], key)
					}

					scanner := &command.ScanCommand{}
					for _, pattern := range []string{"*", "match:*", "other:*", "absent:*"} {
						for _, baseCount := range []int{1, 5, size + 1} {
							cursor := "0"
							var keys []string
							for page := 0; page <= size; page++ {
								count := baseCount + random.Intn(5)
								reply := scanner.Execute(db, [][]byte{[]byte(cursor), []byte("MATCH"), []byte(pattern), []byte("COUNT"), []byte(strconv.Itoa(count))})
								if reply.Type != protocol.Array {
									t.Fatalf("SCAN cursor=%s pattern=%q count=%d: %#v", cursor, pattern, count, reply)
								}
								fields := reply.Value.([]*protocol.Response)
								batch := fields[1].Value.([]string)
								if len(batch) > count {
									t.Fatalf("SCAN cursor=%s returned %d keys, count=%d", cursor, len(batch), count)
								}
								keys = append(keys, batch...)
								cursor = fields[0].Value.(string)
								if cursor == "0" {
									break
								}
							}
							slices.Sort(keys)
							slices.Sort(want[pattern])
							if cursor != "0" || !slices.Equal(keys, want[pattern]) {
								t.Fatalf("pattern=%q base count=%d cursor=%s: got %v, want %v", pattern, baseCount, cursor, keys, want[pattern])
							}
						}
					}
				})
			}
		})
	}
}
