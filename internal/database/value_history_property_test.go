package database

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestBorrowedKeyMutationHistory(t *testing.T) {
	// The core migration carried separate regressions for replacement keys and WATCH.
	for seed := byte(1); seed <= 8; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			rng := rand.NewChaCha8([32]byte{seed})
			random := rand.New(rng)
			db := NewDatabase(0)
			defer db.Close()

			type state struct {
				value    string
				live     bool
				watchers int
				version  uint64
			}
			keys := make([]string, 8)
			model := make([]state, len(keys))
			for i := range keys {
				key := make([]byte, 2+random.IntN(30))
				_, _ = rng.Read(key)
				key[0] = byte(i) // Keep keys distinct and exercise embedded NUL.
				keys[i] = string(key)
			}
			for step := range 256 {
				i := random.IntN(len(keys))
				j := (i + 1 + random.IntN(len(keys)-1)) % len(keys)
				key := []byte(keys[i])
				entry := &model[i]
				op := random.IntN(6)
				switch op {
				case 0, 1:
					value := []byte(fmt.Sprintf("%d:%d", seed, step))
					entry.value, entry.live = string(value), true
					var err error
					if op == 0 {
						err = db.SetBytes(key, &datastruct.DataValue{Value: &datastruct.String{Data: entry.value}})
					} else {
						err = db.SetStringBytes(key, value)
					}
					if err != nil {
						t.Fatalf("step %d: SET: %v", step, err)
					}
					clear(value)
					if entry.watchers > 0 {
						entry.version++
					}
				case 2:
					if model[j].live {
						nx := random.Uint64()%2 == 0
						want := !nx || !entry.live
						renamed, err := db.Rename(keys[j], bytesToString(key), nx)
						if err != nil || renamed != want {
							t.Fatalf("step %d: RENAME = %t, %v; want %t", step, renamed, err, want)
						}
						if want {
							entry.value, entry.live = model[j].value, true
							model[j].live = false
							if model[j].watchers > 0 {
								model[j].version++
							}
							if entry.watchers > 0 {
								entry.version++
							}
						}
					}
				case 3:
					deleted, err := db.DeleteWithError(keys[i])
					if err != nil || deleted != entry.live {
						t.Fatalf("step %d: DELETE = %t, %v; want %t", step, deleted, err, entry.live)
					}
					if entry.live && entry.watchers > 0 {
						entry.version++
					}
					entry.live = false
				case 4:
					if got := db.WatchKeyVersion(bytesToString(key)); got != entry.version {
						t.Fatalf("step %d: WATCH version = %d; want %d", step, got, entry.version)
					}
					entry.watchers++
				case 5:
					if entry.watchers > 0 {
						db.UnwatchKeyVersion(keys[i])
						entry.watchers--
						if entry.watchers == 0 {
							entry.version = 0
						}
					}
				}

				clear(key)
				for k, want := range model {
					got, live, err := db.GetStringCopy([]byte(keys[k]))
					if err != nil || live != want.live || (live && got != want.value) {
						t.Fatalf("step %d op %d: GET slot %d = %q, %t, %v; want %q, %t", step, op, k, got, live, err, want.value, want.live)
					}
					if version := db.KeyVersion(keys[k]); version != want.version {
						t.Fatalf("step %d op %d: key %d version = %d; want %d", step, op, k, version, want.version)
					}
				}
			}
			for i, entry := range model {
				for range entry.watchers {
					db.UnwatchKeyVersion(keys[i])
				}
			}
			for i := range db.versions {
				if db.versions[i].keys != nil {
					t.Fatalf("shard %d retained version entries after final UNWATCH", i)
				}
			}
		})
	}
}

func TestStreamPendingHistoryAcrossRestart(t *testing.T) {
	// Vary consumers, deleted payloads, acknowledgement and history limits
	// for the persisted pending-entry regressions carried by the core migration.
	for seed := byte(1); seed <= 8; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			random := rand.New(rand.NewChaCha8([32]byte{seed}))
			db, cfg := persistentTestDB(t, 0)
			const stream, group = "history-stream", "history-group"
			consumers := []string{"alpha", "beta", "gamma"}
			type pending struct {
				datastruct.StreamEntry
				consumer   string
				deliveries int64
			}
			count := 9 + random.IntN(12)
			model := make([]pending, count)
			for i := range model {
				id := fmt.Sprintf("%d-%d", 100+i/3, i%3)
				fields := []string{"body", fmt.Sprintf("%d:%d", seed, i)}
				if _, err := db.XAdd(stream, id, fields, -1, false); err != nil {
					t.Fatal(err)
				}
				model[i] = pending{StreamEntry: datastruct.StreamEntry{ID: id, Fields: fields}}
			}
			if err := db.XGroupCreate(stream, group, "0-0", false); err != nil {
				t.Fatal(err)
			}
			var deleted, acknowledged []string
			for i := range model {
				entry := &model[i]
				entry.consumer = consumers[(i+random.IntN(len(consumers)))%len(consumers)]
				entry.deliveries = 1
				got, err := db.XReadGroup(group, entry.consumer, stream, ">", 1, false)
				if err != nil || len(got) != 1 || got[0].ID != entry.ID {
					t.Fatalf("initial delivery: %v, %v; want %s", got, err, entry.ID)
				}
				if random.IntN(4) == 0 {
					deleted = append(deleted, entry.ID)
					entry.Fields = nil
				}
				if random.IntN(4) == 0 {
					acknowledged = append(acknowledged, entry.ID)
					entry.deliveries = 0
				}
			}
			if len(deleted) > 0 {
				if got, err := db.XDel(stream, deleted); err != nil || got != int64(len(deleted)) {
					t.Fatalf("XDEL = %d, %v; want %d", got, err, len(deleted))
				}
			}
			if len(acknowledged) > 0 {
				if got, err := db.XAck(stream, group, acknowledged); err != nil || got != int64(len(acknowledged)) {
					t.Fatalf("XACK = %d, %v; want %d", got, err, len(acknowledged))
				}
			}
			for restart := range 2 {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = reopenColdStreamDatabase(t, cfg)
				for _, owner := range consumers {
					limit := 1 + random.IntN(5)
					var expected []datastruct.StreamEntry
					for i := range model {
						entry := &model[i]
						if entry.deliveries > 0 && entry.consumer == owner {
							expected = append(expected, entry.StreamEntry)
							if entry.Fields != nil {
								entry.deliveries++
							}
							if len(expected) == limit {
								break
							}
						}
					}
					got, err := db.XReadGroup(group, owner, stream, "0-0", limit, random.IntN(2) == 0)
					if err != nil || len(got) != len(expected) {
						t.Fatalf("restart %d owner %s history = %v, %v; want %v", restart, owner, got, err, expected)
					}
					for i, entry := range got {
						want := expected[i]
						if entry.ID != want.ID || !slices.Equal(entry.Fields, want.Fields) || (entry.Fields == nil) != (want.Fields == nil) {
							t.Fatalf("restart %d owner %s history[%d] = %#v; want %#v", restart, owner, i, entry, want)
						}
					}
				}
				value, found := db.Get(stream)
				if !found {
					t.Fatal("stream missing after restart")
				}
				state := value.Value.(*datastruct.Stream).FindGroup(group)
				if state == nil || state.LastDeliveredID != model[count-1].ID || len(state.Pel) != count-len(acknowledged) {
					t.Fatalf("restart %d invalid cursor or pending count: %#v", restart, state)
				}
				for _, entry := range model {
					actual := state.FindPelEntry(entry.ID)
					if entry.deliveries == 0 {
						if actual != nil {
							t.Fatalf("restart %d acknowledged ID %s returned to PEL", restart, entry.ID)
						}
					} else if actual == nil || actual.ConsumerName != entry.consumer || actual.DeliveryCount != entry.deliveries {
						t.Fatalf("restart %d PEL %s = %#v; want owner %s, deliveries %d", restart, entry.ID, actual, entry.consumer, entry.deliveries)
					}
				}
			}
		})
	}
}

func TestLRemDirectionalFilter(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	for mask := 0; mask < 64; mask++ {
		var list []string
		for i := 0; i < 6; i++ {
			if mask&(1<<i) != 0 {
				list = append(list, "x")
			} else {
				list = append(list, fmt.Sprint(i))
			}
		}
		for _, count := range []int{math.MinInt, -3, -1, 0, 1, 3, math.MaxInt} {
			if err := db.Set("list", &datastruct.DataValue{Value: &datastruct.List{Data: list}}); err != nil {
				t.Fatal(err)
			}
			work := slices.Clone(list)
			if count < 0 {
				slices.Reverse(work)
			}
			var want []string
			removed := 0
			for _, s := range work {
				if s == "x" && (count == 0 || removed < count || -removed > count) {
					removed++
					continue
				}
				want = append(want, s)
			}
			if count < 0 {
				slices.Reverse(want)
			}
			n, err := db.LRem("list", count, "x")
			got, readErr := db.LRange("list", 0, -1)
			if err != nil || readErr != nil || n != removed || !slices.Equal(got, want) || db.Exists("list") != (len(want) > 0) {
				t.Fatalf("LREM %v count=%d: %d %v (%v, %v); want %d %v", list, count, n, got, err, readErr, removed, want)
			}
		}
	}
}
