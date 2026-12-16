package command

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

func TestExecutionKeysForWrites(t *testing.T) {
	InitDefaultCommands()
	view := DefaultRegistry.Snapshot()
	covered := make(map[string]bool)
	for _, tc := range []struct{ names, args, keys string }{
		{"GETDEL PERSIST INCR DECR", "a", "a"},
		{"SET SETNX GETSET APPEND", "a value", "a"},
		{"SETEX PSETEX RESTORE", "a 10 value", "a"},
		{"GETEX", "a EX 1", "a"},
		{"SETRANGE SETBIT", "a 0 1", "a"},
		{"EXPIRE PEXPIRE EXPIREAT PEXPIREAT INCRBY DECRBY INCRBYFLOAT", "a 10", "a"},
		{"DEL TOUCH UNLINK", "a b a", "a b a"},
		{"BITOP", "OR dst a b", "dst a b"},
		{"MSET MSETNX", "a x b y", "a b"},
		{"RENAME RENAMENX RPOPLPUSH", "a b", "a b"},
		{"LPUSH LPUSHX RPUSH RPUSHX HDEL SADD SREM ZREM", "a x y", "a"},
		{"LPOP RPOP SPOP ZPOPMIN ZPOPMAX", "a 2", "a"},
		{"LREM LSET LTRIM ZREMRANGEBYRANK ZREMRANGEBYSCORE", "a 0 1", "a"},
		{"LMOVE", "a b LEFT RIGHT", "a b"},
		{"LMPOP", "2 a b RIGHT COUNT 3", "a b"},
		{"BLPOP BRPOP", "a b 0", "a b"},
		{"BRPOPLPUSH", "a b 0", "a b"},
		{"BLMOVE", "a b RIGHT LEFT 0", "a b"},
		{"BLMPOP", "0 2 a b LEFT COUNT 3", "a b"},
		{"HSET HMSET", "a f x g y", "a"},
		{"HSETNX HINCRBY HINCRBYFLOAT", "a f 1", "a"},
		{"SMOVE", "a b member", "a b"},
		{"SINTERSTORE SUNIONSTORE SDIFFSTORE", "dst a b", "dst a b"},
		{"ZADD ZINCRBY", "a 1 member", "a"},
		{"ZDIFFSTORE", "dst 2 a b", "dst a b"},
		{"ZINTERSTORE ZUNIONSTORE", "dst 2 a b WEIGHTS 3 4 AGGREGATE MAX", "dst a b"},
		{"XADD", "a * f v", "a"},
		{"XDEL", "a 1-0 2-0", "a"},
		{"XTRIM", "a MAXLEN 2", "a"},
		{"XGROUP", "CREATE a group $ MKSTREAM", "a"},
		{"XREADGROUP", "GROUP streams c COUNT 1 BLOCK 0 STREAMS a >", "a"},
		{"XACK", "a group 1-0", "a"},
	} {
		for _, name := range strings.Fields(tc.names) {
			covered[name] = true
			args := bytes.Fields([]byte(tc.args))
			want := strings.Fields(tc.keys)
			if got, ok := commandKeys(name, args); !ok || !slices.Equal(got, want) {
				t.Errorf("commandKeys(%s) = %q, %v, want %q", name, got, ok, want)
			}
			keys := map[string]struct{}{"prior": {}}
			expected := maps.Clone(keys)
			for _, k := range want {
				expected[k] = struct{}{}
			}
			if !view.AddExecutionKeys(keys, name, args) || !maps.Equal(keys, expected) {
				t.Errorf("%s execution keys = %v, want %v", name, keys, expected)
			}
		}
	}
	for name, spec := range commandSpecs {
		switch name {
		case "WATCH", "COPY", "MOVE", "EVAL", "EVALSHA":
			continue
		}
		if !spec.readonly && spec.keys != (keySpec{}) && !covered[name] {
			t.Errorf("missing execution key case for %s", name)
		}
	}
}

func TestExecutionKeysRejectOpaqueOrInvalidCalls(t *testing.T) {
	InitDefaultCommands()
	view := DefaultRegistry.Snapshot()
	view.Register("CUSTOM", &SetCommand{})
	for _, call := range []string{
		"EVAL script 1 a", "EVALSHA sha 1 a", "COPY a b DB 1", "MOVE a 1",
		"FLUSHDB", "FLUSHALL", "CUSTOM a x", "UNKNOWN a",
		"SET a", "RENAME a b c", "MSET a x b", "ZUNIONSTORE dst 3 a b",
		"ZINTERSTORE dst 0 a", "LMPOP 2 a LEFT", "BLMPOP 0 1 a RIGHT COUNT 0",
		"XREADGROUP GROUP g c STREAMS a b >",
		"XREADGROUP GROUP g c STREAMS a b > >",
	} {
		name, args, _ := strings.Cut(call, " ")
		prior := map[string]struct{}{"prior": {}}
		keys := maps.Clone(prior)
		if view.AddExecutionKeys(keys, name, bytes.Fields([]byte(args))) || !maps.Equal(keys, prior) {
			t.Errorf("%q should leave previous keys unchanged and require exclusive execution, got %v", call, keys)
		}
	}
}

func TestExecutionKeysUseSnapshotHandler(t *testing.T) {
	InitDefaultCommands()
	registry := DefaultRegistry.Snapshot()
	view := registry.Snapshot()
	for _, name := range []string{"SET", "BLPOP"} {
		original, _ := registry.Get(name)
		registry.Register(name, &PingCommand{})
		args := bytes.Fields([]byte("a 1"))
		if got, ok := view.Get(name); !ok || got != original || !view.IsBuiltin(name) {
			t.Errorf("snapshot lost original %s handler", name)
		}
		if registry.IsBuiltin(name) || registry.AddExecutionKeys(make(map[string]struct{}), name, args) {
			t.Errorf("overridden %s still trusted as builtin", name)
		}
	}
}

func TestExecutionKeysNoKeyAndScriptCalls(t *testing.T) {
	InitDefaultCommands()
	view := DefaultRegistry.Snapshot()
	keys := map[string]struct{}{"prior": {}}
	for _, call := range []string{"PING", "TIME", "ECHO v", "HELLO", "CLIENT ID", "COMMAND COUNT", "INFO", "SCRIPT EXISTS s", "KEYS *", "SCAN 0", "DBSIZE", "RANDOMKEY"} {
		name, args, _ := strings.Cut(call, " ")
		if !view.AddExecutionKeys(keys, name, bytes.Fields([]byte(args))) || len(keys) != 1 {
			t.Fatal(call, keys)
		}
	}
	if !AddDeclaredScriptKeys(keys, "EVAL", bytes.Fields([]byte("script 0 arg"))) ||
		!AddDeclaredScriptKeys(keys, "EVALSHA", bytes.Fields([]byte("sha 1 x v"))) ||
		AddDeclaredScriptKeys(keys, "EVAL", bytes.Fields([]byte("script 2 x"))) ||
		!maps.Equal(keys, map[string]struct{}{"prior": {}, "x": {}}) {
		t.Fatal(keys)
	}
	view.Register("PING", &SetCommand{})
	if view.AddExecutionKeys(keys, "PING", nil) || !view.AddExecutionKeys(nil, "GET", [][]byte{[]byte("k")}) {
		t.Fatal("overridden handler or whole-database exclusion")
	}
}

func TestScriptReadScopeStaysExclusiveAfterUnknownCall(t *testing.T) {
	InitDefaultCommands()
	db := database.NewDatabase(0)
	defer db.Close()
	scope := &scriptReadScope{scope: database.ReadExclusions{db: make(map[string]struct{})}}
	for _, name := range []string{"UNKNOWN", "GET"} {
		protocol.ReleaseResponse(scope.execute(db, name, [][]byte{[]byte("a")}))
		if scope.scope != nil {
			t.Fatalf("independent reads enabled after %s", name)
		}
	}
}

func TestScriptReadScopeAllocationBudget(t *testing.T) {
	const peers = 72 << 20
	for _, tc := range []struct {
		allocated, replies uint64
		over               bool
	}{
		{maxScriptAllocations, 0, false},
		{maxScriptAllocations + 1, 0, true},
		{peers + maxScriptAllocations, peers, false},
		{peers + maxScriptAllocations + 1, peers, true},
		{peers, peers + 1, true},
	} {
		if got := overScriptBudget(tc.allocated, tc.replies); got != tc.over {
			t.Errorf("allocated %d, independent %d: over=%t", tc.allocated, tc.replies, got)
		}
	}
}
