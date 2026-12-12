package server

import (
	"context"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

func TestStreamReadEntryPoints(t *testing.T) {
	manager := newExecutionTestManager(t)
	ctx := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
	defer ctx.Cancel()
	call := func(name, want string, args ...string) {
		t.Helper()
		if got := dispatchTestCommand(ctx, manager, name, args...); got != want {
			t.Fatalf("%s %v = %q, want %q", name, args, got, want)
		}
	}
	direct := func(name, want string, args ...string) {
		t.Helper()
		raw := make([][]byte, len(args))
		for i, arg := range args {
			raw[i] = []byte(arg)
		}
		resp := command.DefaultRegistry.Execute(ctx.DB, name, raw)
		defer protocol.ReleaseResponse(resp)
		if got := string(protocol.AppendResponse(nil, resp)); got != want {
			t.Fatalf("direct %s %v = %q, want %q", name, args, got, want)
		}
	}

	const first = "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n"
	const timeoutError = "-ERR timeout is not a float or out of range\r\n"
	const countError = "-ERR value is not an integer or out of range\r\n"
	maxMillis := int64(math.MaxInt64) / int64(time.Millisecond)
	tooMuchTime := strconv.FormatInt(maxMillis+1, 10)
	call("XADD", "$3\r\n1-0\r\n", "s", "1-0", "f", "v")
	call("XADD", "$3\r\n2-0\r\n", "s", "2-0", "f", "w")
	call("XREAD", first, "coUnt", "1", "sTreAms", "s", "0-0")
	call("XREAD", "*-1\r\n", "STREAMS", "s", "$")
	call("XREAD", "*-1\r\n", "BLOCK", "1", "STREAMS", "s", "$")
	call("XREAD", first, "BLOCK", strconv.FormatInt(maxMillis, 10), "COUNT", "1", "STREAMS", "s", "0-0")
	call("XREAD", timeoutError, "BLOCK", tooMuchTime, "BLOCK", "1", "STREAMS", "s", "0-0")
	call("XREAD", countError, "COUNT", "9223372036854775808", "STREAMS", "s", "0-0")
	direct("XREAD", first, "BLOCK", tooMuchTime, "COUNT", "1", "STREAMS", "s", "$")
	direct("XREAD", "$-1\r\n", "STREAMS", "s", "2-0")
	call("EVAL", "$3\r\n1-0\r\n", "return redis.call('XREAD', 'BLOCK', '0', 'COUNT', '1', 'STREAMS', KEYS[1], '$')[1][2][1][1]", "1", "s")
	call("EVAL", "$-1\r\n", "return redis.call('XREAD', 'BLOCK', '0', 'STREAMS', KEYS[1], '2-0')", "1", "s")

	call("XGROUP", "+OK\r\n", "CREATE", "s", "g", "0")
	call("XREADGROUP", first, "GROUP", "g", "c", "NOACK", "COUNT", "1", "STREAMS", "s", ">")
	call("XREADGROUP", "*-1\r\n", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", "0")
	direct("XREADGROUP", "$-1\r\n", "GROUP", "g", "c", "BLOCK", tooMuchTime, "STREAMS", "s", "0")
	call("XREADGROUP", timeoutError, "GROUP", "g", "c", "BLOCK", tooMuchTime, "STREAMS", "s", ">")
	call("XREADGROUP", "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nf\r\n$1\r\nw\r\n", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">")
	call("XDEL", ":1\r\n", "s", "2-0")
	const deleted = "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n2-0\r\n*-1\r\n"
	call("XREADGROUP", deleted, "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", "0")
	direct("XREADGROUP", deleted, "GROUP", "g", "c", "STREAMS", "s", "0")
	call("EVAL", ":1\r\n", "return redis.call('XREADGROUP', 'GROUP', 'g', 'c', 'BLOCK', '0', 'STREAMS', KEYS[1], '0')[1][2][1][2] == false", "1", "s")
	call("MULTI", "+OK\r\n")
	call("XREAD", "+QUEUED\r\n", "BLOCK", "500", "STREAMS", "s", "2-0")
	call("XREADGROUP", "+QUEUED\r\n", "GROUP", "g", "c", "BLOCK", "500", "STREAMS", "s", ">")
	call("XREAD", "+QUEUED\r\n", "BLOCK", "500", "STREAMS", "s", "0-0")
	call("EXEC", "*3\r\n*-1\r\n*-1\r\n"+first)
}

func TestStreamBlockingPlanOwnsArguments(t *testing.T) {
	manager := newExecutionTestManager(t)
	ctx := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
	defer ctx.Cancel()
	if got := dispatchTestCommand(ctx, manager, "XGROUP", "CREATE", "s", "g", "0", "MKSTREAM"); got != "+OK\r\n" {
		t.Fatal(got)
	}
	readArgs := [][]byte{[]byte("BLOCK"), []byte("0"), []byte("STREAMS"), []byte("s"), []byte("$")}
	groupArgs := [][]byte{[]byte("GROUP"), []byte("g"), []byte("c"), []byte("BLOCK"), []byte("0"), []byte("STREAMS"), []byte("s"), []byte(">")}
	read, err := makeBlockingPlan(ctx, "XREAD", readArgs)
	if err != nil {
		t.Fatal(err)
	}
	group, err := makeBlockingPlan(ctx, "XREADGROUP", groupArgs)
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range [][][]byte{readArgs, groupArgs} {
		for _, arg := range args {
			clear(arg)
		}
	}
	if got := dispatchTestCommand(ctx, manager, "XADD", "s", "1-0", "f", "v"); got != "$3\r\n1-0\r\n" {
		t.Fatal(got)
	}
	for _, plan := range []*blockingPlan{read, group} {
		resp, err := plan.try()
		if err != nil || resp == nil {
			t.Fatalf("try after argument reuse: response=%#v err=%v", resp, err)
		}
		protocol.ReleaseResponse(resp)
	}

	reader := NewConnectionContext(ctx.DB, nil, nil)
	defer reader.Cancel()
	readDone := make(chan string, 1)
	go func() {
		readDone <- dispatchTestCommand(reader, manager, "XREAD", "BLOCK", "0", "STREAMS", "s", "$")
	}()
	select {
	case <-reader.waitStarted:
	case <-time.After(time.Second):
		t.Fatal("XREAD failed to register for future entries")
	}
	if got := dispatchTestCommand(ctx, manager, "XADD", "s", "2-0", "f", "w"); got != "$3\r\n2-0\r\n" {
		t.Fatal(got)
	}
	select {
	case got := <-readDone:
		const want = "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nf\r\n$1\r\nw\r\n"
		if got != want {
			t.Errorf("XREAD after notification = %q, want %q", got, want)
		}
	case <-time.After(time.Second):
		t.Fatal("stream write did not wake XREAD")
	}
	if got := dispatchTestCommand(ctx, manager, "XREADGROUP", "GROUP", "g", "c", "NOACK", "STREAMS", "s", ">"); got != "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nf\r\n$1\r\nw\r\n" {
		t.Fatal(got)
	}

	version := ctx.DB.WatchKeyVersion("s")
	defer ctx.DB.UnwatchKeyVersion("s")
	if got := dispatchTestCommand(ctx, manager, "XREADGROUP", "GROUP", "g", "c", "BLOCK", "10", "STREAMS", "s", ">"); got != "*-1\r\n" {
		t.Fatalf("empty XREADGROUP timeout = %q", got)
	}
	if got := ctx.DB.KeyVersion("s"); got != version+1 {
		t.Fatalf("blocking request changed WATCH version from %d to %d, want one update", version, got)
	}
	if got := dispatchTestCommand(ctx, manager, "XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">"); got != "*-1\r\n" {
		t.Fatalf("nonblocking read = %q", got)
	}
	if got := ctx.DB.KeyVersion("s"); got != version+2 {
		t.Fatalf("separate empty request did not update WATCH exactly once: %d to %d", version, got)
	}

	blocked, cancel := context.WithCancel(context.Background())
	waiting := newConnectionContext(blocked, ctx.DB, nil, nil)
	defer waiting.Cancel()
	defer cancel()
	done := make(chan *protocol.Response, 1)
	go func() {
		done <- executeBlockingCommand(waiting, "XREADGROUP", [][]byte{[]byte("GROUP"), []byte("g"), []byte("c"), []byte("BLOCK"), []byte("0"), []byte("STREAMS"), []byte("s"), []byte(">")}, false, false)
	}()
	select {
	case <-waiting.waitStarted:
	case <-time.After(time.Second):
		t.Fatal("reader failed to register")
	}
	cancel()
	select {
	case resp := <-done:
		defer protocol.ReleaseResponse(resp)
		if resp.Type != protocol.Error || resp.Error != context.Canceled {
			t.Fatalf("cancellation returned %#v", resp)
		}
	case <-time.After(time.Second):
		t.Fatal("reader ignored cancellation")
	}
}
