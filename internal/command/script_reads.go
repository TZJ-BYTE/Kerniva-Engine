package command

import (
	"context"
	"sync/atomic"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

type scriptReadKey struct{}
type scriptReadScope struct {
	scope      database.ReadExclusions
	replyBytes *atomic.Uint64
}

// WithScriptReadIsolation is only for a built-in script dispatched under
// database.LockExecution, including an EXEC that reserved its static keys.
func WithScriptReadIsolation(ctx context.Context, db *database.Database) context.Context {
	return context.WithValue(ctx, scriptReadKey{}, db)
}

// KEYS is not exhaustive. While Lua runs, keep all external reads out.
// During a known call admit pure reads of keys untouched so far: they see
// the pre-script value. Retain earlier keys even across pcall failures.
// An opaque call keeps the rest of the script and enclosing EXEC exclusive.
func (s *scriptReadScope) execute(db *database.Database, name string, args [][]byte) *protocol.Response {
	if s == nil || s.scope == nil {
		return DefaultRegistry.Execute(db, name, args)
	}
	view := DefaultRegistry.Snapshot()
	if name == "FLUSHDB" && view.IsBuiltin(name) {
		s.scope[db] = nil
	} else if !view.AddExecutionKeys(s.scope[db], name, args) {
		s.scope = nil
	}
	if s.scope != nil {
		database.AllowScriptReads(db, s.scope, s.replyBytes)
		defer database.EndIndependentReads(db)
	}
	return view.Execute(db, name, args)
}
