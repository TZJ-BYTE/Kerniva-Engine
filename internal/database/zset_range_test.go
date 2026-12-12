package database

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
)

func TestZRangeRankOrder(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()

	entries := []datastruct.ZSetMember{
		{Member: "b", Score: 1}, {Member: "a", Score: 1},
		{Member: "c", Score: -1.5}, {Member: "d", Score: 2.25},
	}
	if _, err := db.ZAdd("z", entries); err != nil {
		t.Fatal(err)
	}
	ascending := []datastruct.ZSetMember{entries[2], entries[1], entries[0], entries[3]}
	for _, reverse := range []bool{false, true} {
		ordered := slices.Clone(ascending)
		if reverse {
			slices.Reverse(ordered)
		}
		for _, withScores := range []bool{false, true} {
			for start := -6; start <= 6; start++ {
				for stop := -6; stop <= 6; stop++ {
					want := []string{}
					for i, entry := range ordered {
						if (i < start && start >= 0) ||
							(i-len(ordered) < start && start < 0) ||
							(i > stop && stop >= 0) ||
							(i-len(ordered) > stop && stop < 0) {
							continue
						}
						want = append(want, entry.Member)
						if withScores {
							want = append(want, strconv.FormatFloat(entry.Score, 'f', -1, 64))
						}
					}
					got, err := db.ZRange("z", start, stop, reverse, withScores)
					if err != nil || got == nil || !slices.Equal(got, want) {
						t.Fatalf("ZRange(%d, %d, %t, %t) = %v, %v, want %v", start, stop, reverse, withScores, got, err, want)
					}
				}
			}
		}
	}

	if got, err := db.ZRange("missing", 0, -1, true, false); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("missing key returned %v, %v", got, err)
	}
}

func TestZSetRangeRemovalMatchesRead(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	entries := []datastruct.ZSetMember{
		{Member: "a", Score: -1}, {Member: "b", Score: 0}, {Member: "c", Score: 0},
		{Member: "d", Score: 2}, {Member: "e", Score: 4},
	}
	for _, byScore := range []bool{false, true} {
		for lo := -7; lo <= 7; lo++ {
			for hi := -7; hi <= 7; hi++ {
				if _, err := db.ZAdd("z", entries); err != nil || !db.Expire("z", 60000) {
					t.Fatalf("prepare: %v", err)
				}
				expiry, _ := db.GetExpireTime("z")
				version := db.WatchKeyVersion("z")
				var want, removed []string
				for i, e := range entries {
					in := (i >= lo || lo < 0) && (i-len(entries) >= lo || lo >= 0) &&
						(i <= hi || hi < 0) && (i-len(entries) <= hi || hi >= 0)
					if byScore {
						in = float64(lo) <= e.Score && e.Score <= float64(hi)
					}
					if in {
						removed = append(removed, e.Member)
					} else {
						want = append(want, e.Member)
					}
				}
				var n int64
				var err error
				if byScore {
					min, max := float64(lo), float64(hi)
					got, readErr := db.ZRangeByScore("z", min, max, false, false)
					count, countErr := db.ZCount("z", min, max)
					if readErr != nil || countErr != nil || !slices.Equal(got, removed) || count != int64(len(removed)) {
						t.Fatalf("score range [%d,%d]: %v %v count=%d %v, want %v", lo, hi, got, readErr, count, countErr, removed)
					}
					n, err = db.ZRemRangeByScore("z", min, max)
				} else {
					n, err = db.ZRemRangeByRank("z", lo, hi)
				}
				got, readErr := db.ZRange("z", 0, -1, false, false)
				if err != nil || readErr != nil || n != int64(len(removed)) || !slices.Equal(got, want) {
					t.Fatalf("byScore=%t [%d,%d]: removed=%d %v, left=%v %v, want remove %v and leave %v", byScore, lo, hi, n, err, got, readErr, removed, want)
				}
				if n > 0 {
					version++
				}
				if ttl, live := db.GetExpireTime("z"); live != (len(want) > 0) || live && ttl != expiry || db.KeyVersion("z") != version {
					t.Fatalf("byScore=%t [%d,%d]: TTL or WATCH changed incorrectly", byScore, lo, hi)
				}
				db.UnwatchKeyVersion("z")
			}
		}
	}
}

func TestZSetScoreOrdering(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	ordered := []datastruct.ZSetMember{
		{Member: "", Score: math.Inf(-1)}, {Member: "a", Score: 0},
		{Member: "a\x00", Score: 0}, {Member: "b", Score: math.Inf(1)},
	}
	if _, err := db.ZAdd("z", ordered); err != nil {
		t.Fatal(err)
	}
	for _, reverse := range []bool{false, true} {
		got, err := db.ZRangeByScore("z", math.Inf(-1), math.Inf(1), true, reverse)
		if err != nil || len(got) != 2*len(ordered) {
			t.Fatalf("range = %v, %v", got, err)
		}
		for i, e := range ordered {
			want := i
			if reverse {
				want = len(ordered) - 1 - i
			}
			rank, ok, err := db.ZRank("z", e.Member, reverse)
			if err != nil || !ok || int(rank) != want || got[2*want] != e.Member || got[2*want+1] != strconv.FormatFloat(e.Score, 'f', -1, 64) {
				t.Fatalf("reverse=%t member=%q rank=%d %v %v range=%v", reverse, e.Member, rank, ok, err, got)
			}
		}
	}
	version := watchKeyForTest(t, db, "z")
	for _, delta := range []float64{math.NaN(), math.Inf(-1)} {
		if _, err := db.ZIncrBy("z", "b", delta); err == nil {
			t.Fatalf("accepted NaN from +Inf + %v", delta)
		}
		if score, ok, err := db.ZScore("z", "b"); err != nil || !ok || !math.IsInf(score, 1) || version != db.KeyVersion("z") {
			t.Fatalf("failed update changed score or version: %v %v %v", score, ok, err)
		}
	}
}

func TestZSetScoreUpdatesAtBudget(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	const member = "b\x00\xff"
	buf := []byte(member)
	addZSetCommitMembers(t, db, "z", datastruct.ZSetMember{Member: "a"}, datastruct.ZSetMember{Member: bytesToString(buf)}, datastruct.ZSetMember{Member: "c"})
	clear(buf)
	db.maxMemory = db.usedMemory
	version := watchKeyForTest(t, db, "z")
	var previous float64
	for i, score := range []float64{-2, 2, 0, 0, -1, 0, 3, -3, 0} {
		buf = []byte(member)
		change := db.ChangeChannel()
		if i%2 == 0 {
			n, err := db.ZAdd("z", []datastruct.ZSetMember{{Member: bytesToString(buf), Score: score}})
			if n != 0 || err != nil {
				t.Fatalf("ZADD at step %d = %d, %v", i, n, err)
			}
		} else if got, err := db.ZIncrBy("z", bytesToString(buf), score-previous); got != score || err != nil {
			t.Fatalf("ZINCRBY at step %d = %v, %v", i, got, err)
		}
		clear(buf)
		version++
		previous = score
		select {
		case <-change:
		default:
			t.Fatalf("write %d did not notify waiters", i)
		}
		want := int64(1)
		if score < 0 {
			want = 0
		} else if score > 0 {
			want = 2
		}
		rank, found, err := db.ZRank("z", member, false)
		items, readErr := db.ZRange("z", 0, -1, false, false)
		if err != nil || readErr != nil || !found || rank != want || len(items) != 3 || items[want] != member ||
			db.usedMemory != db.maxMemory || db.KeyVersion("z") != version {
			t.Fatalf("step %d: rank %d, items %q, version %d, bytes %d", i, rank, items, db.KeyVersion("z"), db.usedMemory)
		}
	}
	if _, err := db.ZIncrBy("z", "new", 1); err == nil || db.KeyVersion("z") != version || db.usedMemory != db.maxMemory {
		t.Fatal("inserting beyond maxmemory should roll back")
	}
}

func BenchmarkZSetIndex(b *testing.B) {
	db := NewDatabase(0)
	defer db.Close()
	entries := make([]datastruct.ZSetMember, 100_000)
	for i := range entries {
		entries[i] = datastruct.ZSetMember{Member: strconv.Itoa(i), Score: float64(i)}
	}
	if _, err := db.ZAdd("z", entries); err != nil {
		b.Fatal(err)
	}
	b.Run("count80pct", func(b *testing.B) {
		for b.Loop() {
			if n, err := db.ZCount("z", 10000, 89999); err != nil || n != 80000 {
				b.Fatal(n, err)
			}
		}
	})
	b.Run("lastRank", func(b *testing.B) {
		for b.Loop() {
			if rank, ok, err := db.ZRank("z", "99999", false); err != nil || !ok || rank != 99999 {
				b.Fatal(rank, ok, err)
			}
		}
	})
	b.Run("scoreWindow", func(b *testing.B) {
		for b.Loop() {
			got, err := db.ZRangeByScore("z", 50000, 50009, false, false)
			if err != nil || len(got) != 10 || got[0] != "50000" || got[9] != "50009" {
				b.Fatal(got, err)
			}
		}
	})
	b.Run("move10", func(b *testing.B) {
		delta := 10.5
		for b.Loop() {
			if _, err := db.ZIncrBy("z", "50000", delta); err != nil {
				b.Fatal(err)
			}
			delta = -delta
		}
	})
}

func BenchmarkZRangeRankWindow(b *testing.B) {
	for _, size := range []int{16, 10000, 100000} {
		b.Run(fmt.Sprintf("members=%d", size), func(b *testing.B) {
			db := NewDatabase(0)
			defer db.Close()
			entries := make([]datastruct.ZSetMember, size)
			for i := range entries {
				entries[i] = datastruct.ZSetMember{Member: strconv.Itoa(i), Score: float64(i)}
			}
			if _, err := db.ZAdd("z", entries); err != nil {
				b.Fatal(err)
			}
			for _, window := range []struct {
				name    string
				stop    int
				reverse bool
				wantLen int
			}{
				{name: "top10", stop: 9, reverse: true, wantLen: 10},
				{name: "reverseAll", stop: -1, reverse: true, wantLen: size},
				{name: "forwardAll", stop: -1, wantLen: size},
			} {
				b.Run(window.name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						got, err := db.ZRange("z", 0, window.stop, window.reverse, false)
						if err != nil || len(got) != window.wantLen {
							b.Fatalf("ZRange returned %d members, %v", len(got), err)
						}
					}
				})
			}
		})
	}
}
