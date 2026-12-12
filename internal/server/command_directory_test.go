package server

import (
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

func TestSelectCommandDirectory(t *testing.T) {
	manager := newExecutionTestManager(t)
	ctx := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
	defer ctx.Cancel()

	for _, tc := range []struct {
		name string
		cmd  string
		args []string
		want string
	}{
		{"select changes connection", "SELECT", []string{"1"}, "+OK\r\n"},
		{"info includes metadata and unknown item", "COMMAND", []string{"INFO", "select", "missing"}, "*2\r\n*6\r\n$6\r\nselect\r\n:2\r\n*0\r\n:0\r\n:0\r\n:0\r\n$-1\r\n"},
		{"getkeys returns no keys", "COMMAND", []string{"GETKEYS", "select", "1"}, "*0\r\n"},
		{"getkeys validates arity", "COMMAND", []string{"GETKEYS", "SELECT"}, "-ERR wrong number of arguments for 'select' command\r\n"},
		{"count includes select", "COMMAND", []string{"COUNT"}, ":164\r\n"},
		{"start transaction", "MULTI", nil, "+OK\r\n"},
		{"reject select in transaction", "SELECT", []string{"0"}, "-ERR SELECT inside MULTI is not allowed\r\n"},
		{"abort transaction", "EXEC", nil, "-EXECABORT Transaction discarded because of previous errors.\r\n"},
	} {
		if got := dispatchTestCommand(ctx, manager, tc.cmd, tc.args...); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.name, got, tc.want)
		}
	}
	db, _ := manager.GetDBByIndex(1)
	if ctx.DB != db {
		t.Error("rejected SELECT changed the connection database")
	}

	reply := dispatchTestCommand(ctx, manager, "EVAL", "return redis.pcall('SELECT', '0')", "0")
	if reply != "-ERR Command 'select' is not allowed from script\r\n" {
		t.Errorf("SELECT in EVAL = %q", reply)
	}

	for _, args := range [][][]byte{nil, {[]byte("0")}} {
		resp := command.DefaultRegistry.Execute(ctx.DB, "SELECT", args)
		if resp.Type != protocol.Error || resp.Error.Error() != "ERR unknown command 'SELECT'" {
			t.Errorf("SELECT through registry with %q = %#v", args, resp)
		}
		protocol.ReleaseResponse(resp)
	}
}
