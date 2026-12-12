package command_test

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/config"
	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

func newIntegerCommandTest(t *testing.T) func(string, ...string) string {
	t.Helper()
	command.InitDefaultCommands()
	cfg := config.DefaultConfig()
	cfg.PersistenceEnabled = false
	manager := database.NewDBManager(cfg)
	t.Cleanup(func() { _ = manager.Close() })
	db := manager.GetDefaultDB()
	return func(name string, args ...string) string {
		raw := make([][]byte, len(args))
		for i, arg := range args {
			raw[i] = []byte(arg)
		}
		resp := command.DefaultRegistry.Execute(db, name, raw)
		defer protocol.ReleaseResponse(resp)
		return string(protocol.AppendResponse(nil, resp))
	}
}

func TestListCommandsRejectInvalidIntegers(t *testing.T) {
	execute := newIntegerCommandTest(t)
	const invalid = "-ERR value is not an integer or out of range\r\n"
	const list = "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n"
	for _, name := range []string{"LRANGE", "LINDEX", "LSET", "LTRIM"} {
		for _, value := range []string{"", "bad", "+1", "-", "18446744073709551617", "-18446744073709551617"} {
			t.Run(name+"/"+value, func(t *testing.T) {
				execute("DEL", "key")
				if got := execute("RPUSH", "key", "a", "b", "c"); got != ":3\r\n" {
					t.Fatal(got)
				}
				var cases [][]string
				switch name {
				case "LRANGE", "LTRIM":
					cases = [][]string{{"key", value, "-1"}, {"key", "0", value}}
				case "LINDEX":
					cases = [][]string{{"key", value}}
				case "LSET":
					cases = [][]string{{"key", value, "new"}}
				}
				for _, args := range cases {
					if got := execute(name, args...); got != invalid {
						t.Errorf("%s %q = %q, want %q", name, args, got, invalid)
					}
					if got := execute("LRANGE", "key", "0", "-1"); got != list {
						t.Errorf("list after %s %q = %q, want %q", name, args, got, list)
					}
				}
			})
		}
	}
	execute("DEL", "key")
	execute("RPUSH", "key", "a", "b", "c")
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"LINDEX", []string{"key", "-1"}, "$1\r\nc\r\n"},
		{"LSET", []string{"key", "-2", "d"}, "+OK\r\n"},
		{"LTRIM", []string{"key", "-2", "-1"}, "+OK\r\n"},
		{"LRANGE", []string{"key", "0", strconv.Itoa(math.MaxInt)}, "*2\r\n$1\r\nd\r\n$1\r\nc\r\n"},
	} {
		if got := execute(tc.name, tc.args...); got != tc.want {
			t.Errorf("%s %q = %q, want %q", tc.name, tc.args, got, tc.want)
		}
	}
}

func TestListMinimumIntegerMagnitude(t *testing.T) {
	execute := newIntegerCommandTest(t)
	execute("RPUSH", "key", "a", "b", "a")
	minimum := strconv.Itoa(math.MinInt)
	if got := execute("LPOS", "key", "a", "RANK", minimum); got != "$-1\r\n" {
		t.Errorf("LPOS without COUNT = %q", got)
	}
	if got := execute("LPOS", "key", "a", "RANK", minimum, "COUNT", "0"); got != "*0\r\n" {
		t.Errorf("LPOS with COUNT = %q", got)
	}
	if got := execute("LREM", "key", minimum, "a"); got != ":2\r\n" {
		t.Errorf("LREM = %q", got)
	}
	if got := execute("LRANGE", "key", "0", "-1"); got != "*1\r\n$1\r\nb\r\n" {
		t.Errorf("remaining list = %q", got)
	}
}

func TestAggregateCommandKeyCounts(t *testing.T) {
	execute := newIntegerCommandTest(t)
	maximum := strconv.Itoa(math.MaxInt)
	const keyCountError = "-ERR numkeys should be greater than 0\r\n"
	const invalidKeys = "-ERR Invalid arguments specified for command\r\n"
	execute("SADD", "s1", "a", "b")
	execute("SADD", "s2", "b")
	execute("ZADD", "z1", "1", "a", "2", "b")
	execute("ZADD", "z2", "3", "b")
	execute("ZADD", "dest", "5", "sentinel")
	for _, name := range []string{"SINTERCARD", "ZINTER", "ZUNION", "ZDIFF", "ZINTERSTORE", "ZUNIONSTORE", "ZDIFFSTORE"} {
		store := strings.HasSuffix(name, "STORE")
		args := func(count string) []string {
			keys := []string{count, "z1"}
			if name == "SINTERCARD" {
				keys[1] = "s1"
			}
			if store {
				keys = append([]string{"dest"}, keys...)
			}
			return keys
		}
		for _, value := range []string{"", "bad", "+1", "0", "-1", "18446744073709551617", "-18446744073709551617"} {
			if got := execute(name, args(value)...); got != keyCountError {
				t.Errorf("%s count %q = %q", name, value, got)
			}
			if got := execute("COMMAND", append([]string{"GETKEYS", name}, args(value)...)...); got != invalidKeys {
				t.Errorf("GETKEYS %s count %q = %q", name, value, got)
			}
		}
		want := "-ERR wrong number of arguments for '" + strings.ToLower(name) + "' command\r\n"
		if got := execute(name, args(maximum)...); got != want {
			t.Errorf("%s MaxInt = %q, want %q", name, got, want)
		}
		if got := execute("COMMAND", append([]string{"GETKEYS", name}, args(maximum)...)...); got != invalidKeys {
			t.Errorf("GETKEYS %s MaxInt = %q", name, got)
		}
		if store {
			if got := execute("ZRANGE", "dest", "0", "-1"); got != "*1\r\n$8\r\nsentinel\r\n" {
				t.Errorf("%s changed destination after error: %q", name, got)
			}
		}
	}

	for _, tc := range []struct {
		name string
		args []string
		want string
		keys string
	}{
		{"SINTERCARD", []string{"2", "s1", "s2", "LIMIT", maximum}, ":1\r\n", "*2\r\n$2\r\ns1\r\n$2\r\ns2\r\n"},
		{"ZINTER", []string{"2", "z1", "z2", "WEIGHTS", "2", "3", "WITHSCORES"}, "*2\r\n$1\r\nb\r\n$2\r\n13\r\n", "*2\r\n$2\r\nz1\r\n$2\r\nz2\r\n"},
		{"ZDIFFSTORE", []string{"dest", "2", "z1", "z2"}, ":1\r\n", "*3\r\n$4\r\ndest\r\n$2\r\nz1\r\n$2\r\nz2\r\n"},
	} {
		if got := execute(tc.name, tc.args...); got != tc.want {
			t.Errorf("%s %q = %q, want %q", tc.name, tc.args, got, tc.want)
		}
		if got := execute("COMMAND", append([]string{"GETKEYS", tc.name}, tc.args...)...); got != tc.keys {
			t.Errorf("GETKEYS %s = %q, want %q", tc.name, got, tc.keys)
		}
	}
}

func TestScanCountIsOnlyAHint(t *testing.T) {
	execute := newIntegerCommandTest(t)
	execute("HSET", "h", "field", "value")
	execute("SADD", "s", "member")
	execute("ZADD", "z", "1", "member")
	for _, query := range [][]string{{"SCAN", "0"}, {"HSCAN", "h", "0"}, {"SSCAN", "s", "0"}, {"ZSCAN", "z", "0"}} {
		want := execute(query[0], query[1:]...)
		got := execute(query[0], append(query[1:], "COUNT", strconv.Itoa(math.MaxInt))...)
		if !strings.HasPrefix(want, "*2\r\n") || got != want {
			t.Errorf("%s large count = %q, want %q", query[0], got, want)
		}
	}
}

func TestExpiryOverflowDoesNotMutateKey(t *testing.T) {
	execute := newIntegerCommandTest(t)
	seconds := strconv.FormatInt(math.MaxInt64/1000+1, 10)
	millis := strconv.FormatInt(math.MaxInt64, 10)
	for _, args := range [][]string{
		{"SET", "key", "new", "EX", seconds}, {"SET", "key", "new", "PX", millis},
		{"SET", "key", "new", "EXAT", seconds}, {"SETEX", "key", seconds, "new"},
		{"PSETEX", "key", millis, "new"}, {"GETEX", "key", "EX", seconds},
		{"GETEX", "key", "PX", millis}, {"GETEX", "key", "EXAT", seconds},
		{"EXPIRE", "key", seconds}, {"EXPIREAT", "key", seconds},
		{"PEXPIRE", "key", millis}, {"EXPIRE", "key", "-" + seconds},
	} {
		if got := execute("SET", "key", "old"); got != "+OK\r\n" {
			t.Fatal(got)
		}
		reply := execute(args[0], args[1:]...)
		value, ttl := execute("GET", "key"), execute("PTTL", "key")
		if !strings.HasPrefix(reply, "-ERR ") || value != "$3\r\nold\r\n" || ttl != ":-1\r\n" {
			t.Errorf("%v = %q, value %q, TTL %q", args, reply, value, ttl)
		}
	}
}

func TestExpiryBoundariesAndAbsoluteRestore(t *testing.T) {
	execute := newIntegerCommandTest(t)
	const maxMillis = "9223372036854775807"
	check := func(want, name string, args ...string) {
		t.Helper()
		if got := execute(name, args...); got != want {
			t.Fatalf("%s = %q, want %q", name, got, want)
		}
	}
	check("+OK\r\n", "SET", "k", "v", "PXAT", maxMillis)
	check(":"+maxMillis+"\r\n", "PEXPIRETIME", "k")
	_, bulk, ok := strings.Cut(execute("DUMP", "k"), "\r\n")
	if !ok || len(bulk) <= 2 {
		t.Fatal("missing serialized value")
	}
	payload := strings.TrimSuffix(bulk, "\r\n")
	check("+OK\r\n", "SET", "k", "old")
	if got := execute("RESTORE", "k", maxMillis, payload, "REPLACE"); !strings.HasPrefix(got, "-ERR ") {
		t.Fatalf("relative RESTORE accepted: %q", got)
	}
	check("$3\r\nold\r\n", "GET", "k")
	check("+OK\r\n", "RESTORE", "k", maxMillis, payload, "ABSTTL", "REPLACE")
	check(":"+maxMillis+"\r\n", "PEXPIRETIME", "k")
	check("$1\r\nv\r\n", "GET", "k")
	check(":1\r\n", "EXPIREAT", "k", "9223372036854775")
	check(":9223372036854775000\r\n", "PEXPIRETIME", "k")
	for _, ttl := range []string{"0", "-1", "-9223372036854775808"} {
		check("+OK\r\n", "SET", "k", "v")
		check(":1\r\n", "PEXPIRE", "k", ttl)
		check(":-2\r\n", "PTTL", "k")
	}
}

func TestInvalidZSetNumbersLeaveDestinationIntact(t *testing.T) {
	execute := newIntegerCommandTest(t)
	if got := execute("ZADD", "dest", "3", "kept"); got != ":1\r\n" {
		t.Fatal(got)
	}
	execute("ZADD", "left", "+inf", "a")
	execute("ZADD", "right", "-inf", "a")
	for _, args := range [][]string{
		{"ZADD", "dest", "2", "new", "NaN", "b"},
		{"ZINCRBY", "dest", "NaN", "kept"},
		{"ZCOUNT", "dest", "NaN", "+inf"},
		{"ZREMRANGEBYSCORE", "dest", "0", "NaN"},
		{"ZUNIONSTORE", "dest", "1", "missing", "WEIGHTS", "NaN"},
		{"ZUNIONSTORE", "dest", "1", "left", "WEIGHTS", "0"},
		{"ZINTERSTORE", "dest", "2", "left", "right", "AGGREGATE", "SUM"},
	} {
		if got := execute(args[0], args[1:]...); !strings.HasPrefix(got, "-ERR ") {
			t.Errorf("%v = %q, want error", args, got)
		}
		if got := execute("ZRANGE", "dest", "0", "-1", "WITHSCORES"); got != "*2\r\n$4\r\nkept\r\n$1\r\n3\r\n" {
			t.Fatalf("after %v: %q", args, got)
		}
	}
}

func TestCountedGetKeysKeepsListAndScriptSyntax(t *testing.T) {
	execute := newIntegerCommandTest(t)
	const invalidKeys = "-ERR Invalid arguments specified for command\r\n"
	for _, name := range []string{"LMPOP", "BLMPOP"} {
		for _, tc := range []struct {
			count string
			want  string
		}{
			{"0", invalidKeys},
			{"+1", invalidKeys},
			{"01", "*1\r\n$3\r\nkey\r\n"},
		} {
			args := []string{tc.count, "key", "LEFT"}
			if name == "BLMPOP" {
				args = append([]string{"0"}, args...)
			}
			if got := execute("COMMAND", append([]string{"GETKEYS", name}, args...)...); got != tc.want {
				t.Errorf("GETKEYS %s count %q = %q, want %q", name, tc.count, got, tc.want)
			}
		}
	}

	const script = "return #KEYS"
	loaded := execute("SCRIPT", "LOAD", script)
	if !strings.HasPrefix(loaded, "$40\r\n") {
		t.Fatalf("SCRIPT LOAD = %q", loaded)
	}
	for name, body := range map[string]string{"EVAL": script, "EVALSHA": loaded[5:45]} {
		for _, tc := range []struct {
			args []string
			want string
			keys string
		}{
			{[]string{"0"}, ":0\r\n", "*0\r\n"},
			{[]string{"+1", "key"}, ":1\r\n", "*1\r\n$3\r\nkey\r\n"},
		} {
			args := append([]string{body}, tc.args...)
			if got := execute(name, args...); got != tc.want {
				t.Errorf("%s %q = %q, want %q", name, args, got, tc.want)
			}
			if got := execute("COMMAND", append([]string{"GETKEYS", name}, args...)...); got != tc.keys {
				t.Errorf("GETKEYS %s %q = %q, want %q", name, args, got, tc.keys)
			}
		}
	}
}
