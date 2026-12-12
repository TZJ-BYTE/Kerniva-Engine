package server

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

func TestMultiPopSharedArguments(t *testing.T) {
	manager := newExecutionTestManager(t)
	ctx := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
	defer ctx.Cancel()

	for _, name := range []string{"LMPOP", "BLMPOP"} {
		call := func(want string, args ...string) {
			t.Helper()
			if name == "BLMPOP" {
				args = append([]string{"0.001"}, args...)
			}
			if got := dispatchTestCommand(ctx, manager, name, args...); got != want {
				t.Errorf("%s %v = %q, want %q", name, args, got, want)
			}
		}
		if got := dispatchTestCommand(ctx, manager, "RPUSH", "l", "a", "b", "c"); got != ":3\r\n" {
			t.Fatal(got)
		}
		const badInteger = "-ERR value is not an integer or out of range\r\n"
		call(badInteger, "18446744073709551617", "l", "LEFT")
		call(badInteger, "1", "l", "LEFT", "COUNT", "18446744073709551617")
		call(badInteger, "+1", "l", "LEFT")
		call(badInteger, "1", "l", "LEFT", "COUNT", "+1")
		call("-ERR wrong number of arguments for '"+strings.ToLower(name)+"' command\r\n", strconv.Itoa(math.MaxInt), "l", "LEFT")
		call("-ERR count should be greater than 0\r\n", "1", "l", "LEFT", "COUNT", "0")
		call("-ERR syntax error\r\n", "1", "l", "MIDDLE")
		call("*2\r\n$1\r\nl\r\n*2\r\n$1\r\nc\r\n$1\r\nb\r\n", "2", "missing", "l", "right", "count", "2")
		call("*2\r\n$1\r\nl\r\n*1\r\n$1\r\na\r\n", "1", "l", "left", "COUNT", strconv.Itoa(math.MaxInt))
		if name == "BLMPOP" {
			call("*-1\r\n", "1", "l", "LEFT")
		} else {
			call("$-1\r\n", "1", "l", "LEFT")
		}
	}
}

func TestBlockingMultiPopOwnsKeys(t *testing.T) {
	manager := newExecutionTestManager(t)
	ctx := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
	defer ctx.Cancel()
	args := [][]byte{[]byte("0"), []byte("1"), []byte("l"), []byte("LEFT")}
	plan, err := makeBlockingPlan(ctx, "BLMPOP", args)
	if err != nil {
		t.Fatal(err)
	}
	clear(args[2])
	dispatchTestCommand(ctx, manager, "RPUSH", "l", "v")
	resp, err := plan.try()
	defer protocol.ReleaseResponse(resp)
	if err != nil || resp == nil {
		t.Fatalf("try after argument reuse: response=%#v err=%v", resp, err)
	}
	if got := string(protocol.AppendResponse(nil, resp)); got != "*2\r\n$1\r\nl\r\n*1\r\n$1\r\nv\r\n" {
		t.Fatal(got)
	}
}
