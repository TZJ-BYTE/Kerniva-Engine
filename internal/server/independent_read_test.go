package server

import (
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/config"
	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

func newDurableExecutionManager(t testing.TB) *database.DBManager {
	t.Helper()
	if os.Getenv("KERNIVA_ENGINE_LIBRARY") == "" {
		t.Skip("set KERNIVA_ENGINE_LIBRARY to test durable execution")
	}
	cfg := config.DefaultConfig()
	cfg.StorageBackend, cfg.PersistenceEnabled = config.StorageGoLog, true
	cfg.PersistenceDurability, cfg.PersistenceWriteMode = "sync", "strong"
	cfg.MaxMemoryPolicy, cfg.ColdStartStrategy = "noeviction", "load_all"
	cfg.DBCount, cfg.DataDir = 2, t.TempDir()
	manager, err := database.NewDBManagerChecked(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := manager.Close(); err != nil {
			t.Error(err)
		}
	})
	command.InitDefaultCommands()
	return manager
}

func pointReadAllowed(db *database.Database, key string) bool {
	_, handled, _ := db.TryCopyDuringExecution(key, nil, func(n int) ([]byte, bool) { return make([]byte, n), true })
	return handled
}

func BenchmarkIndependentGET(b *testing.B) {
	m := newDurableExecutionManager(b)
	db := m.GetDefaultDB()
	ctx := NewConnectionContext(db, nil, nil)
	defer ctx.Cancel()
	const size = 1 << 20
	if err := db.SetStringBytes([]byte("large"), make([]byte, size)); err != nil {
		b.Fatal(err)
	}
	database.LockExecution(db)
	defer database.UnlockExecution(db)
	database.AllowIndependentReads(db, database.ReadExclusions{db: {"other": {}}})
	args := [][]byte{[]byte("large")}
	b.ReportAllocs()
	b.SetBytes(size)
	for b.Loop() {
		out, closeAfter := dispatchCommand(ctx.respBuf[:0], ctx, m, command.DefaultRegistry, "GET", args)
		if closeAfter || len(out) != size+12 {
			b.Fatalf("invalid 1 MiB reply of length %d", len(out))
		}
	}
}

func TestDurableScriptReplyAccounting(t *testing.T) {
	m := newDurableExecutionManager(t)
	db := m.GetDefaultDB()
	other, err := m.GetDBByIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	const n = 64 << 10
	if err := db.SetStringBytes([]byte("s"), make([]byte, n)); err != nil {
		t.Fatal(err)
	}
	if _, err := other.HSet("h", "f", strings.Repeat("x", n)); err != nil {
		t.Fatal(err)
	}
	a, b := NewConnectionContext(db, nil, nil), NewConnectionContext(other, nil, nil)
	defer a.Cancel()
	defer b.Cancel()
	database.LockExecution(db)
	defer database.UnlockExecution(db)
	keys := database.ReadExclusions{db: {"protected": {}}}
	var first, second atomic.Uint64
	database.AllowScriptReads(db, keys, &first)
	read := func(ctx *ConnectionContext, name string, args [][]byte, dst []byte) {
		t.Helper()
		got, ok := tryIndependentRead(dst, ctx, name, args)
		if !ok || len(got) != len(dst)+n+10 {
			t.Fatalf("%s length=%d handled=%t", name, len(got), ok)
		}
	}
	get := [][]byte{[]byte("s")}
	read(a, "GET", get, a.respBuf[:0])
	read(b, "HGET", [][]byte{[]byte("h"), []byte("f")}, b.respBuf[:0])
	read(a, "GET", get, make([]byte, 7, n+17)) // Reusing capacity cannot offset Lua work.
	if got := first.Load(); got != 2*n {
		t.Fatalf("first counter = %d", got)
	}
	database.EndIndependentReads(db)
	database.AllowIndependentReads(db, keys)
	read(a, "GET", get, nil)
	database.EndIndependentReads(db)
	database.AllowScriptReads(db, keys, &second)
	read(a, "GET", get, nil)
	if first.Load() != 2*n || second.Load() != n {
		t.Fatal("independent reply attributed to the wrong script", first.Load(), second.Load())
	}
}

func TestDurableExecutionReadScope(t *testing.T) {
	m := newDurableExecutionManager(t)
	db := m.GetDefaultDB()
	other, err := m.GetDBByIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	a, b := NewConnectionContext(db, nil, nil), NewConnectionContext(other, nil, nil)
	for _, ctx := range []*ConnectionContext{a, b} {
		t.Cleanup(ctx.Cancel)
		if got := dispatchTestCommand(ctx, m, "SET", "x", "before"); got != "+OK\r\n" {
			t.Fatal(got)
		}
	}
	if got := dispatchTestCommand(a, m, "HSET", "hash", "", "v", "empty", ""); got != ":2\r\n" {
		t.Fatal(got)
	}
	tx := NewConnectionContext(db, nil, nil)
	t.Cleanup(tx.Cancel)
	tx.Tx = &TransactionState{
		InMulti: true,
		Watched: []WatchedKey{{DB: other, Key: "watched"}},
		Queue: []QueuedCommand{
			{DB: db, Cmd: "SET", Args: [][]byte{[]byte("x"), []byte("first")}},
			{DB: db, Cmd: "MSET", Args: [][]byte{[]byte("y"), []byte("2"), []byte("z"), []byte("3")}},
			{DB: db, Cmd: "SET", Args: [][]byte{[]byte("x"), []byte("last")}},
		},
	}
	registry := command.DefaultRegistry.Snapshot()
	scope, ok := executionKeys(tx, m, registry, "EXEC", nil)
	if !ok {
		t.Fatal("known transaction did not produce a read scope")
	}
	database.LockExecution(db)
	defer database.UnlockExecution(db)
	database.AllowIndependentReads(db, scope)
	// Simulate a committed prefix inside EXEC. The ordinary operation lock
	// no longer covers x, but the manager still protects it and future keys.
	if err := db.SetStringBytes([]byte("x"), []byte("first")); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"x", "y", "z"} {
		if pointReadAllowed(db, k) {
			t.Fatalf("admitted transaction key %q", k)
		}
	}
	if pointReadAllowed(other, "watched") {
		t.Fatal("admitted watched key in other database")
	}
	for _, tc := range []struct {
		ctx        *ConnectionContext
		name, want string
		args       []string
	}{
		{b, "GET", "$6\r\nbefore\r\n", []string{"x"}},
		{a, "GET", "$-1\r\n", []string{"missing"}},
		{a, "HGET", "$1\r\nv\r\n", []string{"hash", ""}},
		{a, "HGET", "$0\r\n\r\n", []string{"hash", "empty"}},
		{a, "HGET", "$-1\r\n", []string{"hash", "missing"}},
		{a, "GET", "-WRONGTYPE", []string{"hash"}},
		{b, "HGET", "-WRONGTYPE", []string{"x", "field"}},
	} {
		result := make(chan string, 1)
		go func() { result <- dispatchTestCommand(tc.ctx, m, tc.name, tc.args...) }()
		select {
		case got := <-result:
			if !strings.HasPrefix(got, tc.want) {
				t.Fatalf("%s %q = %q", tc.name, tc.args, got)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("independent %s %q stalled", tc.name, tc.args)
		}
	}
	database.EndIndependentReads(db)
	scope, ok = executionKeys(a, m, registry, "COPY", [][]byte{[]byte("x"), []byte("y"), []byte("DB"), []byte("1")})
	if !ok {
		t.Fatal("missing transfer scope")
	}
	database.AllowIndependentReads(db, scope)
	for _, tc := range []struct {
		db      *database.Database
		key     string
		blocked bool
	}{
		{db, "x", true}, {db, "y", false}, {other, "x", false}, {other, "y", true},
	} {
		if pointReadAllowed(tc.db, tc.key) == tc.blocked {
			t.Fatalf("incorrect transfer scope for %d/%q", tc.db.ID(), tc.key)
		}
	}
	database.EndIndependentReads(db)
	scope, ok = executionKeys(a, m, registry, "FLUSHDB", nil)
	if !ok {
		t.Fatal("missing FLUSHDB scope")
	}
	database.AllowIndependentReads(db, scope)
	if pointReadAllowed(db, "missing") {
		t.Fatal("read admitted into database being cleared")
	}
	if !pointReadAllowed(other, "x") {
		t.Fatal("FLUSHDB blocks a different database")
	}
}

func TestWatchChecksLogicalExistenceAfterFailedExpiry(t *testing.T) {
	m := newExecutionTestManager(t)
	db := m.GetDefaultDB()
	ctx := NewConnectionContext(db, nil, nil)
	defer ctx.Cancel()
	if got := dispatchTestCommand(ctx, m, "SET", "k", "old"); got != "+OK\r\n" {
		t.Fatal(got)
	}
	if got := dispatchTestCommand(ctx, m, "WATCH", "k"); got != "+OK\r\n" || !ctx.Tx.Watched[0].Exists {
		t.Fatalf("WATCH did not record a live key: %q", got)
	}
	// Reconstruct the boundary proved in TestFrozenLazyExpiry: the key is
	// logically absent and rollback left its previous version and epoch.
	if !db.Delete("k") {
		t.Fatal("delete")
	}
	ctx.Tx.Watched[0].Version = db.KeyVersion("k")
	dispatchTestCommand(ctx, m, "WATCH", "k") // cannot reset this conflict
	dispatchTestCommand(ctx, m, "SELECT", "1")
	dispatchTestCommand(ctx, m, "MULTI")
	dispatchTestCommand(ctx, m, "SET", "other", "bad")
	if got := dispatchTestCommand(ctx, m, "EXEC"); got != "*-1\r\n" || ctx.DB.Exists("other") {
		t.Fatalf("logical expiry did not abort cross-DB EXEC: %q", got)
	}
}

func TestMixedExecutionReadScope(t *testing.T) {
	m := newDurableExecutionManager(t)
	db := m.GetDefaultDB()
	other, err := m.GetDBByIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	ctx := NewConnectionContext(db, nil, nil)
	defer ctx.Cancel()
	registry := command.DefaultRegistry.Snapshot()
	dispatchTestCommand(ctx, m, "MULTI")
	for _, q := range [][]string{
		{"PING"}, {"COPY", "from", "to", "DB", "0", "DB", "1", "REPLACE"},
		{"MOVE", "x", "1"}, {"EVAL", "return redis.call('SET',ARGV[1],'v')", "1", "declared", "dynamic"},
		{"MSET", "next", "end"}, {"MOVE", "invalid", "0"},
	} {
		if got := dispatchTestCommand(ctx, m, q[0], q[1:]...); got != "+QUEUED\r\n" {
			t.Fatal(q, got)
		}
	}
	scope, ok := executionKeys(ctx, m, registry, "EXEC", nil)
	if !ok {
		t.Fatal("compatible mixed EXEC unexpectedly serialized")
	}
	database.LockExecution(db)
	defer database.UnlockExecution(db)
	database.AllowIndependentReads(db, scope)
	resp := executeQueuedCommand(ctx, m, registry, ctx.Tx.Queue[3])
	defer protocol.ReleaseResponse(resp)
	if !db.Exists("dynamic") {
		t.Fatal("script did not write its undeclared key")
	}
	for _, tc := range []struct {
		db      *database.Database
		key     string
		blocked bool
	}{
		{db, "from", true}, {other, "to", true}, {db, "to", false}, {other, "from", false},
		{db, "x", true}, {other, "x", true}, {db, "declared", true}, {db, "dynamic", true},
		{db, "next", true}, {other, "dynamic", false}, {db, "free", false}, {db, "invalid", false},
	} {
		if pointReadAllowed(tc.db, tc.key) == tc.blocked {
			t.Fatalf("mixed EXEC lost scope for %d/%s", tc.db.ID(), tc.key)
		}
	}
	database.EndIndependentReads(db)
	ctx.Tx.Queue = append([]QueuedCommand{{DB: db, Cmd: "FLUSHDB"}}, ctx.Tx.Queue...)
	scope, ok = executionKeys(ctx, m, registry, "EXEC", nil)
	if !ok || scope[db] != nil || len(scope[other]) != 2 {
		t.Fatalf("FLUSHDB must dominate local keys but retain transfer destinations: %v", scope)
	}
	database.AllowIndependentReads(db, scope)
	opaque := QueuedCommand{DB: db, Cmd: "EVAL", Args: [][]byte{
		[]byte("redis.pcall('UNKNOWN'); return redis.call('PING')"), []byte("0"),
	}}
	defer protocol.ReleaseResponse(executeQueuedCommand(ctx, m, registry, opaque))
	if database.EndIndependentReads(db) != nil {
		t.Fatal("an opaque call reopened its enclosing transaction")
	}
}

func TestQueuedExclusiveCommandDoesNotStopDurableReads(t *testing.T) {
	m := newDurableExecutionManager(t)
	db := m.GetDefaultDB()
	ctx := NewConnectionContext(db, nil, nil)
	t.Cleanup(ctx.Cancel)
	if got := dispatchTestCommand(ctx, m, "SET", "k", "v"); got != "+OK\r\n" {
		t.Fatal(got)
	}
	// Stand in for a slow shared HSET, then wait for an exclusive command
	// to actually queue. A plain RLock would block behind that waiter.
	database.LockSharedExecution(db)
	done := make(chan struct{})
	go func() {
		database.LockExecution(db)
		database.UnlockExecution(db)
		close(done)
	}()
	defer func() {
		database.UnlockSharedExecution(db)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("exclusive command did not finish")
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for database.TryLockSharedExecution(db) {
		database.UnlockSharedExecution(db)
		if time.Now().After(deadline) {
			t.Fatal("exclusive command never queued")
		}
		runtime.Gosched()
	}
	result := make(chan string, 1)
	go func() { result <- dispatchTestCommand(ctx, m, "GET", "k") }()
	select {
	case got := <-result:
		if got != "$1\r\nv\r\n" {
			t.Fatal(got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("independent GET blocked by queued exclusive command")
	}
}

func TestDurableOpaqueCommandsRetainExecutionGate(t *testing.T) {
	m := newDurableExecutionManager(t)
	db := m.GetDefaultDB()
	a, b := NewConnectionContext(db, nil, nil), NewConnectionContext(db, nil, nil)
	t.Cleanup(a.Cancel)
	t.Cleanup(b.Cancel)
	registry := command.DefaultRegistry.Snapshot()
	for _, name := range []string{"FLUSHALL", "EVAL", "EVALSHA", "CUSTOM"} {
		if _, ok := executionKeys(a, m, registry, name, nil); ok {
			t.Fatalf("%s admitted independent reads", name)
		}
	}
	barrier := executionBarrierCommand{make(chan struct{}, 1), make(chan struct{})}
	registry.Register("HSET", barrier)
	var release sync.Once
	unblock := func() { release.Do(func() { close(barrier.resume) }) }
	defer unblock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		dispatchCommand(nil, a, m, registry, "HSET", [][]byte{[]byte("x"), []byte("f"), []byte("y")})
	}()
	select {
	case <-barrier.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("replacement did not run")
	}
	got := make(chan string, 1)
	go func() { got <- dispatchTestCommand(b, m, "GET", "missing") }()
	select {
	case <-got:
		t.Fatal("an opaque replacement used the built-in HSET exception")
	case <-time.After(20 * time.Millisecond):
	}
	unblock()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not finish")
	}
	select {
	case v := <-got:
		if v != "$-1\r\n" {
			t.Fatal(v)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("read did not resume")
	}
}
