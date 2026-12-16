package server

import (
	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

// Do not expose a prefix of EXEC. Reserve every key before WATCH validation
// and keep the union until the last queued command has finished.
func executionKeys(ctx *ConnectionContext, manager *database.DBManager, registry *command.CommandRegistry, cmd string, args [][]byte) (database.ReadExclusions, bool) {
	db := ctx.DB
	scope := database.ReadExclusions{db: make(map[string]struct{})}
	add := func(name string, a [][]byte) bool {
		if !registry.IsBuiltin(name) {
			return false
		}
		switch name {
		case "FLUSHDB":
			scope[db] = nil
			return true
		case "COPY", "MOVE":
			t, err := parseTransfer(manager, db, name, a)
			if err != nil {
				// The same parser will reject this queued operation
				// before it can access any key.
				return true
			}
			scope.Add(db, t.from)
			scope.Add(t.target, t.to)
			return true
		case "EVAL", "EVALSHA":
			return command.AddDeclaredScriptKeys(scope[db], name, a)
		}
		return command.AddBuiltinKeys(scope[db], name, a)
	}
	if cmd != "EXEC" {
		return scope, add(cmd, args)
	}
	tx := ctx.Tx
	if len(args) != 0 || tx == nil || !tx.InMulti || tx.QueueFailed {
		return nil, false
	}
	for _, w := range tx.Watched {
		scope.Add(w.DB, w.Key)
	}
	for _, q := range tx.Queue {
		if q.DB != db || !add(q.Cmd, q.Args) {
			return nil, false
		}
	}
	return scope, true
}

// Only reached by a standalone, well-formed GET/HGET when the ordinary
// execution gate is busy. Fall back without changing dst on any doubt.
func tryIndependentRead(dst []byte, ctx *ConnectionContext, cmd string, args [][]byte) ([]byte, bool) {
	if ctx.requestContext().Err() != nil {
		return dst, false
	}
	ctx.pubsubMu.Lock()
	subscribed := ctx.pubsubSubscriptionCountLocked() > 0
	ctx.pubsubMu.Unlock()
	if subscribed {
		return dst, false
	}
	var field *string
	if cmd == "HGET" {
		f := protocol.BytesToString(args[1])
		field = &f
	}
	out := dst
	found, handled, err := ctx.DB.TryCopyDuringExecution(protocol.BytesToString(args[0]), field, func(n int) ([]byte, bool) {
		var payload []byte
		out, payload = protocol.ReserveBulk(dst, n)
		return payload, cap(out) > cap(dst)
	})
	if !handled || ctx.requestContext().Err() != nil {
		return dst, false
	}
	if row := ctx.traceRequest; row != nil {
		row.ExecutionLock = row.Stamp()
	}
	if err != nil {
		return protocol.AppendErrorString(dst, err.Error()), true
	}
	if !found {
		return protocol.AppendNull(dst), true
	}
	return out, true
}
