package command_test

import "testing"

func TestGetKeysParsesOptions(t *testing.T) {
	execute := newIntegerCommandTest(t)
	const key = "*1\r\n$3\r\nkey\r\n"
	const invalid = "-ERR Invalid arguments specified for command\r\n"
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"XREADGROUP", "GROUP", "STREAMS", "consumer", "STREAMS", "key", ">"}, key},
		{[]string{"XREADGROUP", "GROUP", "group", "streams", "COUNT", "1", "STREAMS", "key", ">"}, key},
		{[]string{"XREAD", "BLOCK", "0", "STREAMS", "first", "second", "0", "$"}, "*2\r\n$5\r\nfirst\r\n$6\r\nsecond\r\n"},
		{[]string{"XREAD", "COUNT", "bad", "STREAMS", "key", "0"}, invalid},
		{[]string{"XREADGROUP", "GROUP", "g", "c", "BLOCK", "9223372036855", "STREAMS", "key", ">"}, invalid},
		{[]string{"LMPOP", "2", "key", "LEFT"}, invalid},
		{[]string{"BLMPOP", "0", "1", "key", "NOPE"}, invalid},
		{[]string{"LMPOP", "1", "key", "LEFT", "COUNT", "0"}, invalid},
		{[]string{"BLMPOP", "0", "1", "key", "RIGHT", "COUNT", "2"}, key},
	} {
		if got := execute("COMMAND", append([]string{"GETKEYS"}, tc.args...)...); got != tc.want {
			t.Errorf("GETKEYS %q = %q, want %q", tc.args, got, tc.want)
		}
	}
}
