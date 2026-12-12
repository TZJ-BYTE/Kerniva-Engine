package database

import (
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSetAlgebraMatchesMembershipModel(t *testing.T) {
	db := NewDatabase(0)
	defer db.Close()
	rng := rand.New(rand.NewSource(17))
	keys := []string{"a", "b", "c", "missing"}
	universe := []string{"", "\x00", "a", "b", "c", "d", "\xff"}
	model := make(map[string]map[string]bool)
	for _, key := range keys[:3] {
		model[key] = make(map[string]bool)
		for _, member := range universe {
			if rng.Intn(2) == 0 {
				model[key][member] = true
				if _, err := db.SAdd(key, []string{member}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for _, operands := range [][]string{
		nil, {"a"}, {"missing"}, {"a", "b"}, {"b", "a", "c"},
		{"a", "a", "b"}, {"a", "missing", "b"}, {"missing", "a"},
	} {
		wantInter, wantUnion, wantDiff := []string{}, []string{}, []string{}
		for _, member := range universe {
			count := 0
			for _, key := range operands {
				if model[key][member] {
					count++
				}
			}
			if count != 0 {
				wantUnion = append(wantUnion, member)
			}
			if count != 0 && count == len(operands) {
				wantInter = append(wantInter, member)
			}
			if count == 1 && model[operands[0]][member] {
				wantDiff = append(wantDiff, member)
			}
		}
		for _, tc := range []struct {
			apply func([]string) ([]string, error)
			want  []string
		}{
			{db.SInter, wantInter}, {db.SUnion, wantUnion}, {db.SDiff, wantDiff},
		} {
			if got, err := tc.apply(operands); got == nil || err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("set operation %q = %q, %v; want %q", operands, got, err, tc.want)
			}
		}
		for _, limit := range []int64{-1, 0, 1, 3, 10} {
			want := int64(len(wantInter))
			if limit > 0 {
				want = min(limit, want)
			}
			if got, err := db.SInterCard(operands, limit); got != want || err != nil {
				t.Errorf("SINTERCARD %q limit %d = %d, %v; want %d", operands, limit, got, err, want)
			}
		}
	}
	if err := db.SetStringBytes([]byte("wrong"), []byte("plain")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.SInterCard([]string{"missing", "wrong"}, 1); err == nil || !strings.HasPrefix(err.Error(), "WRONGTYPE") {
		t.Errorf("SINTERCARD omitted late wrong type: %v", err)
	}
}

func TestSetStoreWithAliasAndIndependentResult(t *testing.T) {
	db, cfg := persistentTestDB(t, 4096)
	for _, key := range []string{"source", "other"} {
		if _, err := db.SAdd(key, []string{"common", key}); err != nil {
			t.Fatal(err)
		}
	}
	expireKeyForTest(t, db, "source", time.Hour)
	source, other := watchKeyForTest(t, db, "source"), watchKeyForTest(t, db, "other")
	if got, err := db.SInterStore("source", []string{"source", "other"}); got != 1 || err != nil {
		t.Fatalf("aliased store = %d, %v", got, err)
	}
	if got, ok := db.GetExpireTime("source"); got != 0 || !ok {
		t.Errorf("aliased destination TTL = %d, %v", got, ok)
	}
	if db.KeyVersion("source") != source+1 || db.KeyVersion("other") != other {
		t.Error("aliased store changed unexpected WATCH versions")
	}
	if got, err := db.SUnionStore("copy", []string{"other"}); got != 2 || err != nil {
		t.Fatalf("single source store = %d, %v", got, err)
	}
	if _, err := db.SRem("copy", []string{"common"}); err != nil {
		t.Fatal(err)
	}
	db = reopenDatabaseForTest(t, db, cfg)
	for key, want := range map[string][]string{"source": {"common"}, "other": {"common", "other"}, "copy": {"other"}} {
		if got, err := db.SMembers(key); err != nil || !slices.Equal(got, want) {
			t.Errorf("recovered %q = %q, %v; want %q", key, got, err, want)
		}
	}
	version, memory := watchKeyForTest(t, db, "source"), db.usedMemory
	closeWALForTest(t, db)
	if _, err := db.SUnionStore("source", []string{"source", "other"}); err == nil {
		t.Fatal("store succeeded with WAL closed")
	}
	if got, err := db.SMembers("source"); err != nil || !slices.Equal(got, []string{"common"}) {
		t.Errorf("rollback left %q, %v", got, err)
	}
	if db.KeyVersion("source") != version || db.usedMemory != memory {
		t.Error("rollback changed WATCH version or memory")
	}
}
