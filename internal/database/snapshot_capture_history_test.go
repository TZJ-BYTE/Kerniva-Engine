package database

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

// Regression for 53ffbf4: sparse shards, expired resident entries, and chunk boundaries
// must not change which binary values or expiration timestamps the snapshot captures.
func TestHistorySnapshotChunksPreserveLiveValues(t *testing.T) {
	const entries = 3041
	keys := make([]string, 0, entries)
	expiredKeys := make(map[int]string)
	for index := 0; len(keys) < entries || len(expiredKeys) < 3; index++ {
		key := fmt.Sprintf("snapshot\x00%d", index)
		shard := getShardIndex(key)
		switch shard {
		case 0, ShardCount / 2, ShardCount - 1:
			if _, exists := expiredKeys[shard]; !exists {
				expiredKeys[shard] = key
			} else if len(keys) < entries {
				keys = append(keys, key)
			}
		}
	}

	type value struct {
		data      string
		expiresAt int64
	}
	now := time.Now()
	for _, liveCount := range []int{0, 1, 31, 32, 33, 95, 96, 97, 2015, 2016, 2017, 3039, 3040, 3041} {
		t.Run(fmt.Sprint(liveCount), func(t *testing.T) {
			db := NewDatabase(0)
			t.Cleanup(func() { db.Close() })
			rng := rand.New(rand.NewSource(int64(liveCount) + 53))
			expected := make(map[string]value, liveCount)
			for _, key := range keys[:liveCount] {
				data := make([]byte, rng.Intn(37))
				rng.Read(data)
				if err := db.SetStringBytes([]byte(key), data); err != nil {
					t.Fatal(err)
				}
				var expiresAt int64
				if rng.Intn(3) == 0 {
					expiresAt = now.Add(time.Hour).UnixMilli() + rng.Int63n(60000)
					if ok, err := db.PExpireAt(key, expiresAt); err != nil || !ok {
						t.Fatalf("PEXPIREAT %q: %t, %v", key, ok, err)
					}
				}
				expected[key] = value{data: string(data), expiresAt: expiresAt}
			}
			for _, key := range expiredKeys {
				if err := db.SetStringBytes([]byte(key), []byte("expired")); err != nil {
					t.Fatal(err)
				}
				// Leave the key physically resident so capture itself must filter it.
				shard := db.getShard(key)
				shard.lock.Lock()
				shard.data[key].ExpireTime = now.Add(-time.Hour).UnixMilli()
				shard.lock.Unlock()
			}

			image, err := captureSnapshot([]*Database{db}, false)
			if err != nil {
				t.Fatal(err)
			}
			if image[0].count != uint64(liveCount) {
				t.Fatalf("captured count = %d, want %d", image[0].count, liveCount)
			}
			for index, chunk := range image[0].chunks {
				if len(chunk) == 0 || cap(chunk) > snapshotMaximumChunk ||
					(index < len(image[0].chunks)-1 && len(chunk) < cap(chunk)) {
					t.Fatalf("unexpected chunk %d: length %d, capacity %d", index, len(chunk), cap(chunk))
				}
				for _, entry := range chunk {
					want, ok := expected[entry.key]
					if !ok {
						t.Fatalf("unexpected or duplicate key %q", entry.key)
					}
					decoded, err := datastruct.DeserializeDataValue(entry.value)
					if err != nil {
						t.Fatalf("decode key %q: %v", entry.key, err)
					}
					var got string
					switch storage := decoded.Value.(type) {
					case *datastruct.BytesString:
						got = string(storage.Data)
					case *datastruct.String:
						got = storage.Data
					default:
						t.Fatalf("key %q decoded as %T", entry.key, decoded.Value)
					}
					if got != want.data || decoded.ExpireTime != want.expiresAt {
						t.Fatalf("key %q: got (%x, %d), want (%x, %d)", entry.key,
							got, decoded.ExpireTime, want.data, want.expiresAt)
					}
					delete(expected, entry.key)
				}
			}
			if len(expected) > 0 {
				t.Fatalf("%d expected keys missing from chunks", len(expected))
			}
		})
	}
}
