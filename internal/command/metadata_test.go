package command

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

func TestBuiltInCommandDirectory(t *testing.T) {
	InitDefaultCommands()
	commands := DefaultRegistry.Commands()
	names := make([]string, 0, len(commandSpecs))
	for name, spec := range commandSpecs {
		cmd, ok := commands[name]
		if !ok || cmd == nil {
			t.Errorf("%s has metadata but no registration", name)
		}
		if spec.serverManaged == (spec.command != nil) {
			t.Errorf("%s must declare exactly one kind of execution", name)
		}
		if managed, ok := cmd.(serverManagedCommand); ok != spec.serverManaged || (ok && string(managed) != name) {
			t.Errorf("%s registered an incorrect execution kind or name", name)
		} else if !ok && reflect.TypeOf(cmd) != reflect.TypeOf(spec.command) {
			t.Errorf("%s registered as %T, want %T", name, cmd, spec.command)
		}
		names = append(names, name)
	}
	if len(commands) != len(names) {
		t.Errorf("registered %d commands with %d descriptions", len(commands), len(names))
	}

	slices.Sort(names)
	all := commandDirectoryReply()
	defer protocol.ReleaseResponse(all)
	if all.Type != protocol.Array {
		t.Fatalf("COMMAND = %#v", all)
	}
	entries := all.Value.([]*protocol.Response)
	if len(entries) != len(names) {
		t.Fatalf("COMMAND lists %d commands, want %d", len(entries), len(names))
	}
	info := commandDirectoryReply(append([]string{"INFO"}, names...)...)
	defer protocol.ReleaseResponse(info)
	if info.Type != protocol.Array {
		t.Fatalf("COMMAND INFO = %#v", info)
	}
	infos := info.Value.([]*protocol.Response)
	if len(infos) != len(entries) {
		t.Fatalf("COMMAND INFO returned %d items, want %d", len(infos), len(entries))
	}
	for i, entry := range entries {
		if entry.Type != protocol.Array {
			t.Errorf("COMMAND entry for %s = %#v", names[i], entry)
			continue
		}
		fields := entry.Value.([]*protocol.Response)
		if len(fields) != 6 || fields[0].Value != strings.ToLower(names[i]) {
			t.Errorf("COMMAND entry %d does not describe %s", i, names[i])
		}
		if got, want := protocol.AppendResponse(nil, infos[i]), protocol.AppendResponse(nil, entry); !slices.Equal(got, want) {
			t.Errorf("COMMAND INFO %s = %q, enumeration = %q", names[i], got, want)
		}
	}
	checkCommandDirectoryReply(t, fmt.Sprintf(":%d\r\n", len(entries)), "COUNT")
}

func TestCommandDirectoryKeyLayouts(t *testing.T) {
	InitDefaultCommands()
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"INFO", "get"}, "*1\r\n*6\r\n$3\r\nget\r\n:2\r\n*1\r\n$8\r\nreadonly\r\n:1\r\n:1\r\n:1\r\n"},
		{[]string{"INFO", "mset"}, "*1\r\n*6\r\n$4\r\nmset\r\n:-3\r\n*1\r\n$5\r\nwrite\r\n:1\r\n:-1\r\n:2\r\n"},
		{[]string{"INFO", "xread"}, "*1\r\n*6\r\n$5\r\nxread\r\n:-4\r\n*2\r\n$8\r\nreadonly\r\n$11\r\nmovablekeys\r\n:0\r\n:0\r\n:0\r\n"},
		{[]string{"GETKEYS", "DEL", "a", "b"}, "*2\r\n$1\r\na\r\n$1\r\nb\r\n"},
		{[]string{"GETKEYS", "MSET", "a", "x", "b", "y"}, "*2\r\n$1\r\na\r\n$1\r\nb\r\n"},
		{[]string{"GETKEYS", "MSET", "a", "x", "b"}, "-ERR wrong number of arguments for 'mset' command\r\n"},
		{[]string{"GETKEYS", "HSET", "h", "a", "x", "b"}, "-ERR wrong number of arguments for 'hset' command\r\n"},
		{[]string{"GETKEYS", "COPY", "a", "b", "DB", "1"}, "*2\r\n$1\r\na\r\n$1\r\nb\r\n"},
		{[]string{"GETKEYS", "BLPOP", "a", "b", "0"}, "*2\r\n$1\r\na\r\n$1\r\nb\r\n"},
		{[]string{"GETKEYS", "BITOP", "OR", "dest", "a"}, "*2\r\n$4\r\ndest\r\n$1\r\na\r\n"},
		{[]string{"GETKEYS", "XGROUP", "CREATE", "a", "group", "$"}, "*1\r\n$1\r\na\r\n"},
		{[]string{"GETKEYS", "EVAL", "return 1", "0", "arg"}, "*0\r\n"},
		{[]string{"GETKEYS", "EVAL", "return 1", "2", "a"}, "-ERR Invalid arguments specified for command\r\n"},
		{[]string{"GETKEYS", "ZINTERSTORE", "dest", "2", "a", "b"}, "*3\r\n$4\r\ndest\r\n$1\r\na\r\n$1\r\nb\r\n"},
		{[]string{"GETKEYS", "BLMPOP", "0", "2", "a", "b", "LEFT"}, "*2\r\n$1\r\na\r\n$1\r\nb\r\n"},
		{[]string{"GETKEYS", "SINTERCARD", "2", "a", "b", "LIMIT", "1"}, "*2\r\n$1\r\na\r\n$1\r\nb\r\n"},
		{[]string{"GETKEYS", "XREAD", "COUNT", "1", "streams", "a", "b", "0", "0"}, "*2\r\n$1\r\na\r\n$1\r\nb\r\n"},
		{[]string{"GETKEYS", "XREAD", "STREAMS", "a", "b", "0"}, "-ERR Invalid arguments specified for command\r\n"},
	} {
		checkCommandDirectoryReply(t, tc.want, tc.args...)
	}
}

func TestCommandDirectoryWithRuntimeRegistration(t *testing.T) {
	InitDefaultCommands()

	const name = "DIRECTORY_TEST_COMMAND"
	DefaultRegistry.Register(strings.ToLower(name), &PingCommand{})
	t.Cleanup(func() {
		DefaultRegistry.mu.Lock()
		defer DefaultRegistry.mu.Unlock()
		delete(DefaultRegistry.commands, name)
	})
	InitDefaultCommands()

	resp := DefaultRegistry.Execute(nil, name, nil)
	if got := string(protocol.AppendResponse(nil, resp)); got != "+PONG\r\n" {
		t.Errorf("runtime command execution = %q", got)
	}
	protocol.ReleaseResponse(resp)
	checkCommandDirectoryReply(t, fmt.Sprintf(":%d\r\n", len(commandSpecs)+1), "COUNT")
	checkCommandDirectoryReply(t, "*1\r\n$-1\r\n", "INFO", name)
	checkCommandDirectoryReply(t, "*0\r\n", "GETKEYS", name)
}

func commandDirectoryReply(args ...string) *protocol.Response {
	raw := make([][]byte, len(args))
	for i, arg := range args {
		raw[i] = []byte(arg)
	}
	return DefaultRegistry.Execute(nil, "COMMAND", raw)
}

func checkCommandDirectoryReply(t *testing.T, want string, args ...string) {
	t.Helper()
	resp := commandDirectoryReply(args...)
	defer protocol.ReleaseResponse(resp)
	if got := string(protocol.AppendResponse(nil, resp)); got != want {
		t.Errorf("COMMAND %v = %q, want %q", args, got, want)
	}
}
