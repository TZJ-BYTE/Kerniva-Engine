package server

import (
	"testing"
	"time"
)

func TestParseBlockTimeout(t *testing.T) {
	for _, tc := range []struct {
		arg  string
		want time.Duration
	}{
		{"0", 0},
		{"-0", 0},
		{"-0e-9999", 0},
		{"0x0p-9999", 0},
		{"1e-9999", time.Nanosecond},
		{"0xep-9999", time.Nanosecond},
		{"0.0000000001", time.Nanosecond},
		{"0.000000001", time.Nanosecond},
		{"0.0000000029", 2 * time.Nanosecond},
		{"1.5", 1500 * time.Millisecond},
	} {
		if got, err := parseBlockTimeout([]byte(tc.arg)); err != nil || got != tc.want {
			t.Errorf("parseBlockTimeout(%q) = %v, %v; want %v", tc.arg, got, err, tc.want)
		}
	}
	for _, arg := range []string{"bad", "NaN", "Inf", "-0.0000000001", "-1e-9999", "-0xep-9999", "9223372037"} {
		if _, err := parseBlockTimeout([]byte(arg)); err == nil {
			t.Errorf("parseBlockTimeout(%q) accepted invalid timeout", arg)
		}
	}
}

func TestTinyPositiveBLPOPTimeout(t *testing.T) {
	manager := newExecutionTestManager(t)
	ctx := NewConnectionContext(manager.GetDefaultDB(), nil, nil)
	defer ctx.Cancel()
	done := make(chan string, 1)
	go func() {
		done <- dispatchTestCommand(ctx, manager, "BLPOP", "empty", "0.0000000001")
	}()
	select {
	case got := <-done:
		if got != "*-1\r\n" {
			t.Fatalf("BLPOP on an empty list = %q, want null array", got)
		}
	case <-time.After(time.Second):
		ctx.Cancel()
		<-done
		t.Fatal("positive BLPOP timeout did not expire")
	}
}
